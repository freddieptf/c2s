use async_trait::async_trait;
use libsql::params;
use libsql::Builder;
use libsql::Connection;
use libsql::Transaction;
use log::error;
use regex::Regex;
use serde::Deserialize;
use std::io;
use std::{
    collections::HashMap,
    fmt::{self},
    path::Path,
    sync::{Arc, Mutex},
};

use crate::change_log::Changes;
use crate::change_log::{DocRef, Event};

#[derive(Debug)]
pub enum DbError {
    CacheLock,
    DbError(String),
    RequestError(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::CacheLock => {
                write!(f, "Request is already in progress",)
            }
            DbError::DbError(details) => write!(f, "{}", details),
            DbError::RequestError(details) => write!(f, "{}", details),
        }
    }
}

impl From<libsql::Error> for DbError {
    fn from(value: libsql::Error) -> Self {
        DbError::DbError(format!("{}", value))
    }
}

impl From<serde_json::Error> for DbError {
    fn from(value: serde_json::Error) -> Self {
        DbError::RequestError(format!("{}", value))
    }
}

#[async_trait]
pub trait Database: Send + Sync + 'static {
    async fn get_sequence(&self, id: &str) -> Result<Option<String>, DbError>;

    async fn save_batch(
        &self,
        log_id: &str,
        batch_seq: u64,
        feed_id: &str,
        feed_seq: &str,
        items: Vec<Event>,
    ) -> Result<(), DbError>;

    async fn apply_changes(
        &self,
        handler_id: &str,
        batch_seq: u64,
        feed_id: &str,
        table_config: &TableConfig,
    ) -> Result<(), DbError>;

    async fn create_table(&self, table: &TableConfig) -> Result<(), DbError>;

    async fn delete_docs(&self, log_seq: u64) -> Result<(), DbError>;
}

#[async_trait]
pub trait Remote: Send + Sync + 'static {
    async fn get_changes(
        &self,
        since: Option<String>,
        selector: Option<String>,
    ) -> Result<Changes, reqwest::Error>;

    async fn get_docs(
        &self,
        doc_ids: Vec<DocRef>,
    ) -> Result<Vec<serde_json::Value>, reqwest::Error>;
}

#[derive(Deserialize, Clone)]
pub struct Column {
    pub name: String,
    pub expr: String,
    pub r#type: String,
}

#[derive(Deserialize, Clone)]
pub struct Aggregates {
    pub fields: Vec<Column>,
    pub group_by: Vec<Column>,
}

pub struct TableConfig {
    pub name: String,
    pub cols: Vec<Column>,
    pub pks: Vec<String>,
    pub aggr: Option<Aggregates>,
}

pub struct Sqlite {
    conn: Connection,
    client: Arc<Box<dyn Remote>>,
    doc_requests: Mutex<HashMap<String, Option<()>>>,
}

impl Sqlite {
    pub async fn new(
        path: impl AsRef<Path>,
        client: Arc<Box<dyn Remote>>,
    ) -> Result<Self, DbError> {
        let conn = Builder::new_local(path).build().await?.connect()?;
        Self::setup_db(&conn).await?;
        Ok(Sqlite {
            conn,
            client,
            doc_requests: Mutex::new(HashMap::new()),
        })
    }

    async fn setup_db(conn: &Connection) -> Result<(), DbError> {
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
            return Err(DbError::CacheLock);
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
                return Err(DbError::DbError(format!("{}", err)));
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

    async fn copy_table(
        &self,
        batch_seq: &u64,
        table_name: &str,
        feed_id: &str,
        cols: &Vec<Column>,
    ) -> Result<(), DbError> {
        let col_names: Vec<String> = cols.iter().map(|c| c.name.clone()).collect();
        let col_exprs: Vec<String> = cols.iter().map(|c| c.expr.clone()).collect();
        let excluded: Vec<String> = cols
            .iter()
            .map(|c| format!("{}=EXCLUDED.{}", &c.name, &c.name))
            .collect();

        let cte = r#"
            WITH ordered_log AS (
                SELECT 
                    *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY COALESCE(event_time, rowid) DESC) AS n 
                FROM 
                    log
                WHERE
                    batch_seq=?1 AND feed_id=?2
            )
        "#;

        let delete = format!(
            r#"
            {cte}
            DELETE FROM 
                {table_name} 
            WHERE id IN ( 
                SELECT id FROM ordered_log WHERE deleted is true AND n=1
            );
            "#
        );

        let upsert = format!(
            r#"
            {cte}
            INSERT INTO {table_name} ({}) 
                SELECT 
                    {} 
                FROM 
                    ordered_log l
                LEFT OUTER JOIN 
                    doc d
                ON 
                    l.id=d.id
                WHERE
                    l.deleted IS NOT TRUE AND l.n=1
            ON CONFLICT DO UPDATE SET {};
            "#,
            col_names.join(", "),
            col_exprs.join(", "),
            excluded.join(", ")
        );

        let tx = self.conn.transaction().await?;
        tx.execute(&delete, params![batch_seq, feed_id]).await?;
        tx.execute(&upsert, params![batch_seq, feed_id]).await?;
        tx.commit().await?;

        Ok(())
    }

    async fn recalculate_aggregrates(
        &self,
        batch_seq: &u64,
        feed_id: &str,
        table: &TableConfig,
    ) -> Result<(), DbError> {
        let aggr = table.aggr.clone().unwrap();
        let col_names: Vec<String> = table.cols.iter().map(|c| c.name.clone()).collect();

        let mut select_params = Vec::new();
        let mut excluded = Vec::new();
        for col in &aggr.fields {
            if col.expr.to_lowercase().starts_with("count")
                || col.expr.to_lowercase().starts_with("sum")
            {
                excluded.push(format!(
                    "{}={}+EXCLUDED.{}",
                    &col.name, &col.name, &col.name
                ));
            } else {
                error!("unknown aggregrate fn {}", col.expr);
            }
            select_params.push(col.expr.clone());
        }
        let group_keys: Vec<String> = aggr.group_by.iter().map(|c| c.expr.clone()).collect();

        select_params.extend(group_keys.clone());

        let delete = format!(
            r#"
            WITH changes AS 
                (SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY COALESCE(event_time, rowid) DESC) AS n FROM log)
            INSERT INTO {} ({})
                SELECT 
                    {}
                FROM
                    changes l
                LEFT JOIN 
                    doc d ON l.id=d.id
                WHERE
                   batch_seq=?1 AND feed_id=?2 AND l.deleted IS TRUE AND l.n > 1
                GROUP BY
                    {}
            ON CONFLICT DO UPDATE SET {}
        "#,
            table.name,
            &col_names.join(", "),
            &select_params.join(", "),
            &group_keys.join(", "),
            excluded.join(", ").replace("+", "-")
        );

        let insert = format!(
            r#"
            WITH changes AS 
                (SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY COALESCE(event_time, rowid) DESC) AS n FROM log)
            INSERT INTO {} ({})
                SELECT 
                    {}
                FROM
                    changes l
                LEFT JOIN 
                    doc d ON l.id=d.id
                WHERE
                   batch_seq=?1 AND feed_id=?2 AND l.deleted IS NOT TRUE AND l.n=1
                GROUP BY
                    {}
            ON CONFLICT DO UPDATE SET {}
        "#,
            table.name,
            &col_names.join(", "),
            &select_params.join(", "),
            &group_keys.join(", "),
            excluded.join(", ")
        );

        let update = format!(
            r#"
            "#
        );

        let tx = self.conn.transaction().await?;
        tx.execute(&delete, params![batch_seq, feed_id]).await?;
        tx.execute(&insert, params![batch_seq, feed_id]).await?;
        tx.execute(&update, params![batch_seq, feed_id]).await?;
        tx.commit().await?;

        Ok(())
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
                .execute(params![doc["reported_date"].as_i64().unwrap(), &id, &rev])
                .await?;
            insert_doc.reset();
            update_log.reset();
        }
        tx.commit().await?;
        Ok(())
    }
}

#[async_trait]
impl Database for Sqlite {
    async fn get_sequence(&self, id: &str) -> Result<Option<String>, DbError> {
        let mut rows = self
            .conn
            .query("SELECT seq from sequences WHERE id=?1", params!(id))
            .await?;
        if let Some(row) = rows.next().await? {
            Ok(row.get(0)?)
        } else {
            Ok(Some("0".to_string()))
        }
    }

    async fn save_batch(
        &self,
        log_id: &str,
        batch_seq: u64,
        feed_id: &str,
        feed_seq: &str,
        items: Vec<Event>,
    ) -> Result<(), DbError> {
        let tx = self.conn.transaction().await?;
        let mut chg_stmt = tx
            .prepare(
                "INSERT INTO log (id, rev, deleted, feed_id, batch_seq) VALUES(?1, ?2, ?3, ?4, ?5)",
            )
            .await?;
        for event in items {
            chg_stmt
                .execute(params![
                    event.id,
                    event.changes[0].rev.clone(),
                    event.deleted,
                    feed_id,
                    batch_seq,
                ])
                .await?;
            chg_stmt.reset();
        }
        self.set_sequence(&tx, feed_id, feed_seq).await?;
        self.set_sequence(&tx, log_id, &batch_seq.to_string())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn apply_changes(
        &self,
        handler_id: &str,
        batch_seq: u64,
        feed_id: &str,
        table_config: &TableConfig,
    ) -> Result<(), DbError> {
        self.prepare_changes(&batch_seq, feed_id).await?;
        if let Some(_) = &table_config.aggr {
            self.recalculate_aggregrates(&batch_seq, feed_id, table_config)
                .await?;
        } else {
            self.copy_table(&batch_seq, &table_config.name, feed_id, &table_config.cols)
                .await?;
        }
        let tx = self.conn.transaction().await?;
        self.set_sequence(&tx, handler_id, &batch_seq.to_string())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn create_table(&self, table: &TableConfig) -> Result<(), DbError> {
        let cols: Vec<String> = table
            .cols
            .iter()
            .map(|c| format!("{} {}", &c.name, &c.r#type))
            .collect();
        let q = format!(
            "CREATE TABLE IF NOT EXISTS {} ({}, PRIMARY KEY({}))",
            table.name,
            cols.join(", "),
            table.pks.join(", ")
        );
        self.conn.execute(&q, params![]).await?;
        Ok(())
    }

    async fn delete_docs(&self, log_seq: u64) -> Result<(), DbError> {
        todo!()
    }
}

#[cfg(test)]
mod test {
    use chrono::Utc;

    use super::*;
    use crate::change_log::Rev;

    #[tokio::test]
    async fn copy_table() {
        let client: Arc<Box<dyn Remote>> = Arc::new(Box::new(TestClient {}));
        let db = Sqlite::new(":memory:", client.clone()).await.unwrap();

        let (events, docs, table_config) = get_test_events(5);
        db.create_table(&table_config).await.unwrap();

        let batch_seq: u64 = 1;
        db.save_batch("log_id", batch_seq.clone(), "feed_id", "0", events)
            .await
            .unwrap();
        db.save_docs(docs.clone()).await.unwrap();
        db.copy_table(
            &batch_seq,
            &table_config.name,
            "feed_id",
            &table_config.cols,
        )
        .await
        .unwrap();

        let mut results = db
            .conn
            .query(
                &format!("select id, age from {}", table_config.name),
                params![],
            )
            .await
            .unwrap();

        let mut result_map: HashMap<String, u64> = HashMap::new();
        while let Some(row) = results.next().await.unwrap() {
            let (id, age): (String, u64) = (row.get(0).unwrap(), row.get(1).unwrap());
            result_map.insert(id, age);
        }

        for doc in docs {
            assert_eq!(
                result_map.get(doc["_id"].as_str().unwrap()).unwrap(),
                &doc["age"].as_u64().unwrap()
            );
        }
    }

    #[tokio::test]
    async fn recalculate_aggregates() {
        todo!()
    }

    struct TestClient {}
    #[async_trait]
    impl Remote for TestClient {
        async fn get_docs(
            &self,
            docs: Vec<DocRef>,
        ) -> Result<Vec<serde_json::Value>, reqwest::Error> {
            todo!()
        }
        async fn get_changes(
            &self,
            since: Option<String>,
            selector: Option<String>,
        ) -> Result<Changes, reqwest::Error> {
            todo!()
        }
    }

    fn get_test_events(count: u64) -> (Vec<Event>, Vec<serde_json::Value>, TableConfig) {
        let mut cols = Vec::new();
        cols.push(Column {
            name: "id".to_string(),
            expr: "doc->>'_id'".to_string(),
            r#type: "TEXT".to_string(),
        });
        cols.push(Column {
            name: "age".to_string(),
            expr: "doc->>'age'".to_string(),
            r#type: "INTEGER".to_string(),
        });

        let test_table = TableConfig {
            name: "test_table".to_string(),
            cols,
            pks: ["id".to_string()].to_vec(),
            aggr: None,
        };

        let mut docs = Vec::new();
        let mut events = Vec::new();
        let revs = vec![Rev {
            rev: "0_rev".to_string(),
        }];
        let s = Utc::now().timestamp_millis();
        for i in 1..count {
            events.push(Event {
                id: format!("{}", i),
                seq: format!("{}", i),
                changes: revs.clone(),
                deleted: None,
            });
            docs.push(
                serde_json::from_str(&format!(
                    r#"{{ "_id": "{}", "_rev": "{}_rev", "age": {}, "reported_date": {} }}"#,
                    i,
                    0,
                    1 + i,
                    s
                ))
                .unwrap(),
            );
        }
        (events, docs, test_table)
    }
}
