use async_trait::async_trait;
use c2s_sink::{Changeset, DocRef, Function, Remote, Sink, View, ViewKind};
use libsql::{params, Builder, Connection, Transaction};
use std::{
    collections::HashMap,
    fmt,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Debug)]
pub enum DbError {
    AlreadyInProgress,
    Error(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::AlreadyInProgress => {
                write!(f, "Request is already in progress",)
            }
            DbError::Error(details) => write!(f, "{}", details),
        }
    }
}

impl std::error::Error for DbError {}

pub type DbResult<T> = Result<T, DbError>;

impl From<libsql::Error> for DbError {
    fn from(value: libsql::Error) -> Self {
        DbError::Error(format!("{}", value))
    }
}

impl From<serde_json::Error> for DbError {
    fn from(value: serde_json::Error) -> Self {
        DbError::Error(format!("{}", value))
    }
}

pub struct Sqlite {
    conn: Connection,
    client: Arc<Box<dyn Remote<Error = reqwest::Error>>>,
    doc_requests: Mutex<HashMap<String, Option<()>>>,
}

impl Sqlite {
    pub async fn new(
        path: impl AsRef<Path>,
        client: Arc<Box<dyn Remote<Error = reqwest::Error>>>,
    ) -> Result<Self, DbError> {
        let conn = Builder::new_local(path).build().await?.connect()?;
        Self::setup_db(&conn).await?;
        Ok(Sqlite {
            conn,
            client,
            doc_requests: Mutex::new(HashMap::new()),
        })
    }

    async fn setup_db(conn: &Connection) -> DbResult<()> {
        conn.execute_batch(
            "
            BEGIN;
            CREATE TABLE IF NOT EXISTS sequences (id TEXT PRIMARY KEY, seq TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS log (
                id TEXT, 
                rev TEXT,
                deleted BOOLEAN,
                feed_id TEXT NOT NULL, 
                batch_seq INTEGER NOT NULL,
                event_time TIMESTAMP, 
                PRIMARY KEY(id, rev)
            );
            CREATE TABLE IF NOT EXISTS doc (
                id TEXT,
                rev TEXT,
                doc JSON NOT NULL,
                PRIMARY KEY (id, rev),
                FOREIGN KEY (id, rev) REFERENCES log(id, rev)
            );
            CREATE INDEX IF NOT EXISTS log_batch ON log(feed_id, batch_seq);
            CREATE INDEX IF NOT EXISTS log_doc ON log(id, feed_id);
            COMMIT;",
        )
        .await?;
        Ok(())
    }

    async fn set_sequence(&self, tx: &Transaction, id: &str, seq: &str) -> Result<(), DbError> {
        tx.execute(
            "INSERT INTO sequences VALUES(?1, ?2) ON CONFLICT DO UPDATE SET seq = EXCLUDED.seq",
            params![id, seq],
        )
        .await?;
        Ok(())
    }

    async fn get_batch(&self, batch_seq: &u64, feed_id: &str) -> Result<Vec<DocRef>, DbError> {
        let mut rows = self
            .conn
            .query(
                "SELECT id, rev FROM log WHERE batch_seq = ?1 AND feed_id = ?2",
                params![batch_seq, feed_id],
            )
            .await?;
        let mut results = Vec::new();
        while let Some(row) = rows.next().await? {
            results.push(DocRef {
                id: row.get(0)?,
                rev: row.get(1)?,
            });
        }
        Ok(results)
    }

    fn acquire_fetch_lock(&self, feed_id: &str, batch_seq: &u64) -> Result<(), DbError> {
        let mut requests = self.doc_requests.lock().unwrap();
        if requests.contains_key(&format!("{}/{}", feed_id, batch_seq)) {
            return Err(DbError::AlreadyInProgress);
        }
        requests.insert(format!("{}/{}", feed_id, batch_seq), None);
        Ok(())
    }

    fn release_fetch_lock(&self, feed_id: &str, batch_seq: &u64) {
        let mut requests = self.doc_requests.lock().unwrap();
        requests.remove(&format!("{}/{}", feed_id, batch_seq));
    }

    async fn fetch_docs(
        &self,
        batch_seq: &u64,
        feed_id: &str,
    ) -> Result<Vec<serde_json::Value>, DbError> {
        self.acquire_fetch_lock(feed_id, batch_seq)?;
        let doc_refs = match self.get_batch(batch_seq, feed_id).await {
            Ok(refs) => refs,
            Err(err) => {
                self.release_fetch_lock(feed_id, batch_seq);
                return Err(err);
            }
        };
        let docs = match self.client.get_docs(doc_refs).await {
            Ok(docs) => docs,
            Err(err) => {
                self.release_fetch_lock(feed_id, batch_seq);
                return Err(DbError::Error(format!("{}", err)));
            }
        };
        self.release_fetch_lock(feed_id, batch_seq);
        Ok(docs)
    }

    async fn prepare_changes(&self, batch_seq: &u64, feed_id: &str) -> Result<(), DbError> {
        let row = self.conn.query(
            "SELECT COUNT(log.id), COUNT(doc.id) FROM log LEFT OUTER JOIN doc ON log.id=doc.id AND log.rev=doc.rev WHERE log.batch_seq = ?1 AND log.feed_id = ?2", 
            params![batch_seq, feed_id]).await?.next().await?.unwrap();
        let (log_count, doc_count): (u64, u64) = (row.get(0)?, row.get(1)?);
        if doc_count == log_count {
            return Ok(());
        }
        let docs = self.fetch_docs(batch_seq, feed_id).await?;
        self.save_docs(docs).await?;
        Ok(())
    }

    /// The batch as weighted rows: `changes(_weight, <fields>)`, holding each
    /// changed document's previous version at -1 and its new version at +1.
    /// Takes `?1 = batch_seq` and `?2 = feed_id`.
    fn changes_cte(view: &View) -> String {
        let fields: Vec<String> = view
            .fields
            .iter()
            .map(|f| format!("{} AS {}", f.expr, f.name))
            .collect();
        format!(
            r#"
            WITH current AS (
                SELECT id, rev, deleted
                FROM (
                    SELECT id, rev, deleted,
                        ROW_NUMBER() OVER (PARTITION BY id ORDER BY rowid DESC) AS n
                    FROM log
                    WHERE batch_seq = ?1 AND feed_id = ?2
                )
                WHERE n = 1
            ),
            previous AS (
                SELECT l.id, l.rev, l.deleted
                FROM current c
                JOIN log l ON l.rowid = (
                    SELECT rowid FROM log INDEXED BY log_doc
                    WHERE id = c.id AND feed_id = ?2 AND batch_seq < ?1
                    ORDER BY rowid DESC
                    LIMIT 1
                )
            ),
            versions AS (
                SELECT -1 AS _weight, d.doc
                FROM previous v JOIN doc d ON d.id = v.id AND d.rev = v.rev
                WHERE v.deleted IS NOT TRUE
                UNION ALL
                SELECT 1 AS _weight, d.doc
                FROM current v JOIN doc d ON d.id = v.id AND d.rev = v.rev
                WHERE v.deleted IS NOT TRUE
            ),
            changes AS (SELECT _weight, {} FROM versions)
            "#,
            fields.join(", ")
        )
    }

    /// The query that computes a batch's `_delta`, and the statements that
    /// fold it into the view's table.
    fn delta_queries(view: &View) -> (String, Vec<String>) {
        let name = &view.name;
        let cte = Self::changes_cte(view);
        match &view.kind {
            ViewKind::Copy { columns, key } => {
                let cols = columns.join(", ");
                let key = key.join(", ");
                let updates: Vec<String> = columns
                    .iter()
                    .map(|c| format!("{c} = EXCLUDED.{c}"))
                    .collect();
                (
                    format!("{cte} SELECT * FROM changes"),
                    vec![
                        format!(
                            "DELETE FROM {name} WHERE ({key}) IN \
                             (SELECT {key} FROM _delta WHERE _weight < 0)"
                        ),
                        format!(
                            "INSERT INTO {name} ({cols}) \
                             SELECT {cols} FROM _delta WHERE _weight > 0 \
                             ON CONFLICT DO UPDATE SET {}",
                            updates.join(", ")
                        ),
                    ],
                )
            }
            ViewKind::Aggregate {
                group_by,
                aggregates,
            } => {
                let mut selects: Vec<String> = group_by
                    .iter()
                    .map(|g| format!("{} AS {}", g.expr, g.name))
                    .collect();
                for aggregate in aggregates {
                    let filter = aggregate.filter.as_deref().unwrap_or("TRUE");
                    let (value, filter) = match &aggregate.function {
                        Function::Count(expr) => (
                            "_weight".to_string(),
                            format!("({expr}) IS NOT NULL AND ({filter})"),
                        ),
                        Function::Sum(expr) => (format!("_weight * ({expr})"), filter.to_string()),
                    };
                    selects.push(format!(
                        "COALESCE(SUM({value}) FILTER (WHERE {filter}), 0) AS {}",
                        aggregate.name
                    ));
                }
                selects.push("SUM(_weight) AS _rows".to_string());
                let positions: Vec<String> = (1..=group_by.len()).map(|i| i.to_string()).collect();

                // `IS` rather than `=`, so that NULL keys match each other.
                let same_group: Vec<String> = group_by
                    .iter()
                    .map(|g| format!("{name}.{0} IS d.{0}", g.name))
                    .collect();
                let same_group = same_group.join(" AND ");
                let totals: Vec<&str> = aggregates
                    .iter()
                    .map(|a| a.name.as_str())
                    .chain(["_rows"])
                    .collect();
                let adds: Vec<String> = totals
                    .iter()
                    .map(|c| format!("{c} = {name}.{c} + d.{c}"))
                    .collect();
                let cols: Vec<&str> = group_by
                    .iter()
                    .map(|g| g.name.as_str())
                    .chain(totals)
                    .collect();
                let cols = cols.join(", ");

                (
                    format!(
                        "{cte} SELECT {} FROM changes GROUP BY {}",
                        selects.join(", "),
                        positions.join(", ")
                    ),
                    vec![
                        format!(
                            "UPDATE {name} SET {} FROM _delta d WHERE {same_group}",
                            adds.join(", ")
                        ),
                        format!(
                            "INSERT INTO {name} ({cols}) SELECT {cols} FROM _delta d \
                             WHERE NOT EXISTS (SELECT 1 FROM {name} WHERE {same_group})"
                        ),
                        format!("DELETE FROM {name} WHERE _rows = 0"),
                    ],
                )
            }
        }
    }

    /// Column names and definitions, and the primary key, of a view's table.
    fn table_layout(view: &View) -> (Vec<(String, String)>, Vec<String>) {
        match &view.kind {
            ViewKind::Copy { columns, key } => {
                let columns = columns
                    .iter()
                    .map(|name| {
                        let field = view.fields.iter().find(|f| &f.name == name);
                        let r#type = field.map_or("", |f| f.r#type.as_str());
                        let not_null = if key.contains(name) { " NOT NULL" } else { "" };
                        (name.clone(), format!("{type}{not_null}"))
                    })
                    .collect();
                (columns, key.clone())
            }
            ViewKind::Aggregate {
                group_by,
                aggregates,
            } => {
                let key: Vec<String> = group_by.iter().map(|g| g.name.clone()).collect();
                let mut columns: Vec<(String, String)> =
                    key.iter().map(|k| (k.clone(), String::new())).collect();
                columns.extend(aggregates.iter().map(|a| {
                    let r#type = match a.function {
                        Function::Count(_) => "INTEGER",
                        Function::Sum(_) => "NUMERIC",
                    };
                    (a.name.clone(), r#type.to_string())
                }));
                columns.push(("_rows".to_string(), "INTEGER NOT NULL".to_string()));
                (columns, key)
            }
        }
    }

    fn position_id(view: &str) -> String {
        format!("view:{view}")
    }

    async fn save_docs(&self, docs: Vec<serde_json::Value>) -> Result<(), DbError> {
        let tx = self.conn.transaction().await?;
        let mut insert_doc = tx.prepare("INSERT INTO doc VALUES(?1, ?2, ?3)").await?;
        let mut update_log = tx
            .prepare("UPDATE log SET event_time=?1 WHERE id=?2 AND rev=?3")
            .await?;
        for doc in docs {
            let id = doc["_id"].as_str().unwrap();
            let rev = doc["_rev"].as_str().unwrap();
            insert_doc
                .execute(params![&id, &rev, serde_json::to_string(&doc)?])
                .await?;
            update_log
                .execute(params![doc["reported_date"].as_i64(), &id, &rev])
                .await?;
            insert_doc.reset();
            update_log.reset();
        }
        tx.commit().await?;
        Ok(())
    }
}

#[async_trait]
impl Sink for Sqlite {
    type Error = DbError;

    async fn get_sequence(&self, id: &str) -> DbResult<String> {
        let mut rows = self
            .conn
            .query("SELECT seq from sequences WHERE id=?1", params!(id))
            .await?;

        if let Some(row) = rows.next().await? {
            Ok(row.get(0)?)
        } else {
            Ok("0".to_string())
        }
    }

    async fn log_change(
        &self,
        log_id: &str,
        batch_seq: u64,
        feed_id: &str,
        changeset: Changeset,
    ) -> DbResult<()> {
        let tx = self.conn.transaction().await?;
        let chg_stmt = tx
            .prepare(
                "INSERT INTO log (id, rev, deleted, feed_id, batch_seq) VALUES(?1, ?2, ?3, ?4, ?5)",
            )
            .await?;
        for event in changeset.changes {
            chg_stmt
                .execute(params![
                    event.id,
                    event.rev,
                    event.deleted,
                    feed_id,
                    batch_seq,
                ])
                .await?;
            chg_stmt.reset();
        }
        self.set_sequence(&tx, feed_id, &changeset.seq).await?;
        self.set_sequence(&tx, log_id, &batch_seq.to_string())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn applied_batch(&self, view: &str) -> DbResult<u64> {
        let seq = self.get_sequence(&Self::position_id(view)).await?;
        seq.parse()
            .map_err(|_| DbError::Error(format!("view {view}: bad position {seq:?}")))
    }

    async fn apply_changes(&self, batch_seq: u64, feed_id: &str, view: &View) -> DbResult<()> {
        let applied = self.applied_batch(&view.name).await?;
        if batch_seq <= applied {
            return Ok(());
        }
        // Skipping a batch would leave its changes out of the totals for good.
        if batch_seq != applied + 1 {
            return Err(DbError::Error(format!(
                "view {}: got batch {batch_seq} after batch {applied}",
                view.name
            )));
        }
        self.prepare_changes(&batch_seq, feed_id).await?;

        let (delta, statements) = Self::delta_queries(view);
        // The totals and the position commit together, so that a batch is never
        // counted twice. Dropping the transaction on error rolls it back.
        let tx = self.conn.transaction().await?;
        tx.execute(
            &format!("CREATE TEMP TABLE _delta AS {delta}"),
            params![batch_seq, feed_id],
        )
        .await?;
        for statement in statements {
            tx.execute(&statement, params![]).await?;
        }
        tx.execute("DROP TABLE _delta", params![]).await?;
        self.set_sequence(&tx, &Self::position_id(&view.name), &batch_seq.to_string())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn create_view(&self, view: &View) -> DbResult<()> {
        let (columns, key) = Self::table_layout(view);
        let definitions: Vec<String> = columns
            .iter()
            .map(|(name, definition)| format!("{name} {definition}"))
            .collect();
        let query = format!(
            "CREATE TABLE IF NOT EXISTS {} ({}, PRIMARY KEY({}))",
            view.name,
            definitions.join(", "),
            key.join(", ")
        );
        self.conn.execute(&query, params![]).await?;

        // A table left over from another definition would not be updated correctly.
        let mut rows = self
            .conn
            .query(
                "SELECT name FROM pragma_table_info(?1)",
                params![view.name.clone()],
            )
            .await?;
        let mut existing = Vec::new();
        while let Some(row) = rows.next().await? {
            existing.push(row.get::<String>(0)?);
        }
        if !existing.iter().eq(columns.iter().map(|(name, _)| name)) {
            return Err(DbError::Error(format!(
                "table {0} exists with different columns. Drop it and delete the \
                 '{1}' row from `sequences` to rebuild it",
                view.name,
                Self::position_id(&view.name)
            )));
        }
        Ok(())
    }

    async fn delete_docs(&self, log_seq: u64) -> DbResult<()> {
        todo!()
    }
}

#[cfg(test)]
mod tests;
