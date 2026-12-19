//! Keeps views up to date from a stream of document changes, and hands the
//! changed rows to output sinks.
//!
//! The engine stores one small row per document (the feed's fields, not the
//! document). For each batch it treats a changed document's old row as weight
//! -1 and its new row as weight +1, adds those weights to every view, and
//! records which output rows changed in an outbox. Sinks read the outbox at
//! their own pace. Everything for a batch commits in one transaction.

mod aggregate;
pub mod config;
mod join;
mod migrate;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use c2s_core::{
    quote_ident, Batch, Change, Column, ColumnType, DocChange, Sink, SinkError, Status, Value,
    ViewSchema,
};
use config::{Config, Source, View, ViewKind};
use libsql::{params, Builder, Connection};
use log::info;
use tokio::sync::{watch, Mutex};
use tokio::task::JoinHandle;

#[derive(Debug)]
pub enum EngineError {
    /// The config does not match the state built from an earlier one.
    Changed(String),
    /// A document did not fit what a field or view expects.
    Data(String),
    /// The engine's own database failed.
    Sql(String),
    Sink(SinkError),
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EngineError::Changed(m) | EngineError::Data(m) | EngineError::Sql(m) => f.write_str(m),
            EngineError::Sink(e) => write!(f, "sink: {e}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<libsql::Error> for EngineError {
    fn from(e: libsql::Error) -> Self {
        EngineError::Sql(e.to_string())
    }
}

impl From<SinkError> for EngineError {
    fn from(e: SinkError) -> Self {
        EngineError::Sink(e)
    }
}

pub struct Engine {
    conn: Connection,
    /// The database, to open connections that only read: for the metrics and
    /// for a snapshot. In WAL mode a reader does not wait for the writer or
    /// hold it up, and sees the state as of the start of its transaction. Each
    /// use opens a connection of its own, since a transaction is on a
    /// connection and two at once on one would be one. There is none for a
    /// state kept in memory, which has no second connection to share.
    reads: Option<libsql::Database>,
    config: Config,
    /// The connection is shared, and a transaction on it would also catch the
    /// statements of anyone else using it. Every use takes this lock first.
    lock: Mutex<()>,
    /// The number of the latest batch, for waking the sink workers.
    notify: watch::Sender<u64>,
    /// Pause after a failed delivery, doubling up to the second value.
    retry: (Duration, Duration),
    /// About how many changed rows go to a sink in one call.
    max_rows: usize,
    status: Arc<Status>,
}

/// How many purged documents are removed in one go.
const PURGE_PAGE: usize = 500;

/// How long a snapshot may take before the log says so.
const LONG_SNAPSHOT: std::time::Duration = std::time::Duration::from_secs(60);

fn sqlite_type(ty: ColumnType) -> &'static str {
    match ty {
        ColumnType::Text | ColumnType::Timestamp => "TEXT",
        ColumnType::Integer | ColumnType::Boolean => "INTEGER",
        ColumnType::Real => "REAL",
    }
}

fn feed_table(feed: &str) -> String {
    quote_ident(&format!("feed_{feed}"))
}

fn view_table(view: &str) -> String {
    quote_ident(&format!("v_{view}"))
}

/// The columns of a row as the arguments of `json_array`. SQLite writes a
/// real with 15 digits there, which is not what was stored, so reals are
/// written with the 17 that read back exactly.
fn row_json(columns: &[Column]) -> String {
    columns
        .iter()
        .map(|c| {
            let name = quote_ident(&c.name);
            match c.ty {
                ColumnType::Real => format!(
                    "CASE WHEN {name} IS NULL THEN NULL ELSE json(printf('%!.17g', {name})) END"
                ),
                _ => name,
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn names(columns: &[&str]) -> String {
    columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ")
}

impl Engine {
    pub async fn open(config: Config) -> Result<Engine, EngineError> {
        let db = Builder::new_local(&config.state).build().await?;
        let conn = db.connect()?;
        // Others may read the file while we write, and the reverse.
        conn.query("PRAGMA journal_mode = WAL", ()).await?;
        conn.query("PRAGMA busy_timeout = 5000", ()).await?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS outbox (
                 view TEXT NOT NULL, batch INTEGER NOT NULL, op INTEGER NOT NULL, row TEXT NOT NULL);
             CREATE INDEX IF NOT EXISTS outbox_view ON outbox (view, batch);
             CREATE TABLE IF NOT EXISTS acks (
                 sink TEXT NOT NULL, view TEXT NOT NULL, batch INTEGER NOT NULL,
                 PRIMARY KEY (sink, view));
             CREATE TABLE IF NOT EXISTS pruned (view TEXT PRIMARY KEY, upto INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS live (
                 feed TEXT NOT NULL, id TEXT NOT NULL, gen INTEGER NOT NULL,
                 PRIMARY KEY (feed, id)) WITHOUT ROWID;",
        )
        .await?;
        let status = Arc::new(Status::new(
            config.feeds.iter().map(|f| f.id.as_str()),
            config.sinks.iter().map(|s| s.id.as_str()),
        ));
        let mut engine = Engine {
            conn,
            reads: None,
            config,
            lock: Mutex::new(()),
            notify: watch::channel(0).0,
            retry: (Duration::from_secs(1), Duration::from_secs(60)),
            max_rows: 10_000,
            status,
        };
        if engine.config.state != ":memory:" {
            engine.reads = Some(db);
        }
        engine.keep_column_order().await?;
        engine.set_up().await?;
        let batch = engine.batch().await?;
        engine.notify.send_replace(batch);
        Ok(engine)
    }

    pub fn with_retry(mut self, initial: Duration, max: Duration) -> Self {
        self.retry = (initial, max);
        self
    }

    /// Sets about how many changed rows go to a sink in one call.
    pub fn with_max_rows(mut self, max_rows: usize) -> Self {
        self.max_rows = max_rows;
        self
    }

    /// What the process reports about itself. The readers and the sinks'
    /// workers write to it.
    pub fn status(&self) -> Arc<Status> {
        self.status.clone()
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    async fn meta(&self, key: &str) -> Result<Option<String>, EngineError> {
        let mut rows = self
            .conn
            .query("SELECT value FROM meta WHERE key = ?1", params![key])
            .await?;
        match rows.next().await? {
            Some(row) => Ok(Some(row.get(0)?)),
            None => Ok(None),
        }
    }

    async fn set_meta(&self, key: &str, value: &str) -> Result<(), EngineError> {
        self.conn
            .execute(
                "INSERT INTO meta (key, value) VALUES (?1, ?2)
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                params![key, value],
            )
            .await?;
        Ok(())
    }

    /// Puts the columns of each copy view in the order its table was built
    /// with, and any new ones after them, which is where a sink adds them.
    async fn keep_column_order(&mut self) -> Result<(), EngineError> {
        for i in 0..self.config.views.len() {
            let key = format!("def:view:{}", self.config.views[i].name);
            let Some(stored) = self.meta(&key).await? else {
                continue;
            };
            let stored = stored_columns(&stored);
            let ViewKind::Copy { columns, .. } = &mut self.config.views[i].kind else {
                continue;
            };
            columns.sort_by_key(|c| stored.iter().position(|s| s == c).unwrap_or(stored.len()));
        }
        Ok(())
    }

    /// Creates the tables for feeds and views, and refuses a config that no
    /// longer matches what is stored.
    async fn set_up(&self) -> Result<(), EngineError> {
        let _guard = self.lock.lock().await;
        let mut current: u64 = self
            .meta("batch")
            .await?
            .map_or(0, |b| b.parse().unwrap_or(0));

        for source in &self.config.sources {
            let key = format!("def:feed:{}", source.id);
            let definition = source.definition();
            match self.meta(&key).await? {
                Some(stored) if stored == definition => {}
                Some(stored) => self.migrate_source(source, &stored).await?,
                None => self.create_source(source).await?,
            }
        }

        for view in &self.config.views {
            let source = &view.input;
            let key = format!("def:view:{}", view.name);
            let definition = view.definition();
            match self.meta(&key).await? {
                Some(stored) if !same_view(&stored, &definition) => {
                    if let Some(added) = added_columns(&stored, &definition) {
                        current = self.grow_view(view, &added, current).await?;
                        continue;
                    }
                    return Err(EngineError::Changed(format!(
                        "view {} was changed since its table was built. Restore the old config, \
                         or rename the view to add it as a new one",
                        view.name
                    )));
                }
                Some(stored) => {
                    // Older state also holds the source's fields in the definition.
                    if stored != definition {
                        self.set_meta(&key, &definition).await?;
                    }
                }
                None => {
                    // A view added later is filled from the rows already stored,
                    // and its sinks start from a snapshot.
                    let tx = self.conn.transaction().await?;
                    create_view_table(&tx, view, source).await?;
                    if let Some(join) = &view.join {
                        let (left, right) = self.sides(view, join);
                        for statement in join::indexes(left, right, join) {
                            tx.execute(&statement, ()).await?;
                        }
                    }
                    if current > 0 {
                        for statement in self.stored_rows(view) {
                            tx.execute(&statement, ()).await?;
                        }
                        apply_view(&tx, view, source, None).await?;
                        tx.execute("DROP TABLE _changes", ()).await?;
                    }
                    tx.execute(
                        "INSERT OR REPLACE INTO pruned (view, upto) VALUES (?1, ?2)",
                        params![view.name.clone(), current as i64],
                    )
                    .await?;
                    tx.execute(
                        "INSERT INTO meta (key, value) VALUES (?1, ?2)",
                        params![key, definition],
                    )
                    .await?;
                    tx.commit().await?;
                }
            }
        }
        self.check_views().await?;
        self.ensure_indexes().await
    }

    /// Runs what each view does with changes once, on none, and undoes it. A
    /// field a view still uses that the source no longer has, or a mistake
    /// in an expression, is found now and not when the first change arrives.
    /// A view that joins is run for the changes of each side.
    async fn check_views(&self) -> Result<(), EngineError> {
        for view in &self.config.views {
            let changed: Vec<&Source> = match &view.join {
                None => vec![&view.input],
                Some(join) => {
                    let (left, right) = self.sides(view, join);
                    vec![left, right]
                }
            };
            for source in changed {
                let fields: Vec<&str> = source.fields.iter().map(|f| f.name.as_str()).collect();
                // Dropping the transaction undoes the tables made on the way.
                let tx = self.conn.transaction().await?;
                tx.execute(
                    &format!(
                        "CREATE TEMP TABLE _changes AS SELECT 1 AS _weight, _id, {} FROM {} WHERE false",
                        names(&fields),
                        feed_table(&source.id)
                    ),
                    (),
                )
                .await?;
                match &view.join {
                    None => apply_view(&tx, view, source, None).await?,
                    Some(join) => {
                        let (left, right) = self.sides(view, join);
                        apply_joined(&tx, view, (left, right, join), &source.id, 0).await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Adds columns to a copy view and fills them from the stored rows. The
    /// sinks get the rows whose values this changes. Returns the number of
    /// the latest batch, which is a new one if any had been applied.
    async fn grow_view(
        &self,
        view: &View,
        added: &[String],
        current: u64,
    ) -> Result<u64, EngineError> {
        let source = &view.input;
        let schema = view.schema(source);
        let table = view_table(&view.name);
        let number = current + 1;
        let tx = self.conn.transaction().await?;
        for column in schema.columns.iter().filter(|c| added.contains(&c.name)) {
            tx.execute(
                &format!(
                    "ALTER TABLE {table} ADD COLUMN {} {}",
                    quote_ident(&column.name),
                    sqlite_type(column.ty)
                ),
                (),
            )
            .await?;
            // Rows still waiting for a sink need a value for it too.
            tx.execute(
                "UPDATE outbox SET row = json_insert(row, '$[#]', NULL) WHERE view = ?1",
                params![view.name.clone()],
            )
            .await?;
        }
        if current > 0 {
            // Every row is taken out and put back. Those that come back the
            // same cancel in the outbox.
            tx.execute(
                &format!(
                    "INSERT INTO outbox (view, batch, op, row)
                     SELECT ?1, ?2, -1, json_array({}) FROM {table}",
                    row_json(&schema.columns)
                ),
                params![view.name.clone(), number as i64],
            )
            .await?;
            tx.execute(&format!("DELETE FROM {table}"), ()).await?;
            for statement in self.stored_rows(view) {
                tx.execute(&statement, ()).await?;
            }
            apply_view(&tx, view, source, Some(number)).await?;
            tx.execute("DROP TABLE _changes", ()).await?;
            put_meta(&tx, "batch", &number.to_string()).await?;
        }
        put_meta(&tx, &format!("def:view:{}", view.name), &view.definition()).await?;
        tx.commit().await?;
        info!("view {} has new columns: {}", view.name, added.join(", "));
        Ok(if current > 0 { number } else { 0 })
    }

    /// Makes sure the indexes views look rows up by exist. Rebuilding the
    /// table of a source drops its indexes.
    async fn ensure_indexes(&self) -> Result<(), EngineError> {
        let mut statements = vec![];
        for view in &self.config.views {
            if let Some(join) = &view.join {
                let (left, right) = self.sides(view, join);
                statements.extend(join::indexes(left, right, join));
            }
            if let ViewKind::Aggregate {
                group_by,
                aggregates,
            } = &view.kind
            {
                if aggregate::extremes(aggregates).next().is_some() {
                    let rows = feed_table(&view.input.id);
                    statements.extend(aggregate::group_indexes(
                        &view.name, &rows, group_by, aggregates,
                    ));
                }
            }
        }
        for statement in &statements {
            self.conn.execute(statement, ()).await?;
        }
        self.drop_unused_indexes(&statements).await
    }

    /// Drops the indexes that views once needed and none does now, such as
    /// those of a view that was taken out of the config. Each write of the
    /// source pays for an index. This includes the group index of earlier
    /// versions. Only the kinds made here are looked at, and one is kept if a
    /// statement makes it.
    async fn drop_unused_indexes(&self, wanted: &[String]) -> Result<(), EngineError> {
        let mut rows = self
            .conn
            .query(
                "SELECT name FROM sqlite_master WHERE type = 'index'
                 AND (name LIKE 'j\\_%' ESCAPE '\\' OR name LIKE 'v\\_%\\_\\_extreme' ESCAPE '\\'
                      OR name LIKE 'v\\_%\\_\\_groups' ESCAPE '\\')",
                (),
            )
            .await?;
        let mut names = vec![];
        while let Some(row) = rows.next().await? {
            names.push(row.get::<String>(0)?);
        }
        drop(rows);
        for name in names {
            let quoted = quote_ident(&name);
            if wanted.iter().any(|s| s.contains(&quoted)) {
                continue;
            }
            info!("dropping index {name}, which no view uses");
            self.conn
                .execute(&format!("DROP INDEX IF EXISTS {quoted}"), ())
                .await?;
        }
        Ok(())
    }

    /// Creates the table of a source that has none. If its feeds were read
    /// before, they are read again from the start in the background, since
    /// the documents were not kept for this source.
    async fn create_source(&self, source: &Source) -> Result<(), EngineError> {
        let read = self.feeds_read(source).await?;
        let tx = self.conn.transaction().await?;
        tx.execute(&create_table(source, &feed_table(&source.id)), ())
            .await?;
        for feed in &read {
            start_backfill(&tx, feed).await?;
        }
        put_meta(
            &tx,
            &format!("def:feed:{}", source.id),
            &source.definition(),
        )
        .await?;
        tx.commit().await?;
        if !read.is_empty() {
            info!(
                "source {} is new: reading {} again in the background",
                source.id,
                read.join(", ")
            );
        }
        Ok(())
    }

    /// Brings the table of a source in line with its changed definition. The
    /// rows it holds are corrected by reading its feeds again.
    async fn migrate_source(&self, source: &Source, stored: &str) -> Result<(), EngineError> {
        let refuse = |why: String| {
            EngineError::Changed(format!(
                "source {} was changed in a way that cannot be applied: {why}. Restore the old \
                 config, or delete {} and each sink's tables to start over",
                source.id, self.config.state
            ))
        };
        let plan = migrate::plan(stored, source).map_err(refuse)?;
        // A column of a view has the type its field had when the view was
        // built, and views are not rebuilt, so a field they read keeps its type.
        for name in &plan.retyped {
            let view = self
                .config
                .views
                .iter()
                .find(|v| reads(v, &source.id) && mentions(v, &source.id, name));
            if let Some(view) = view {
                return Err(refuse(format!(
                    "field {name} changed type, and view {} uses it. Add a view under \
                     another name that reads it, and take this one out",
                    view.name
                )));
            }
        }
        let read = self.feeds_read(source).await?;
        let table = feed_table(&source.id);

        let tx = self.conn.transaction().await?;
        if plan.share {
            // The rows stored so far came from the one feed that was read.
            let owner = match read.as_slice() {
                [] => source.feeds[0].clone(),
                [one] => one.clone(),
                _ => return Err(refuse("several of its feeds were read already".into())),
            };
            let kept: Vec<&str> = plan
                .stored
                .iter()
                .map(String::as_str)
                .filter(|name| source.field(name).is_some())
                .collect();
            let next = feed_table(&format!("{}__shared", source.id));
            let columns = names(&kept);
            for statement in [
                create_table(source, &next),
                format!(
                    "INSERT INTO {next} (_id, feed, {columns}) SELECT _id, '{owner}', {columns} FROM {table}"
                ),
                format!("DROP TABLE {table}"),
                format!("ALTER TABLE {next} RENAME TO {table}"),
            ] {
                tx.execute(&statement, ()).await?;
            }
        }
        // Columns the source no longer has are taken out, so that nothing of
        // them lingers and the name can be used again.
        let raw = format!("feed_{}", source.id);
        for name in plan.gone.iter().filter(|_| !plan.share) {
            drop_column(&tx, &raw, name).await?;
        }
        for field in plan.add.iter().filter(|_| !plan.share) {
            // Tables from before columns were dropped may still have it.
            drop_column(&tx, &raw, &field.name).await?;
            tx.execute(
                &format!(
                    "ALTER TABLE {table} ADD COLUMN {} {}",
                    quote_ident(&field.name),
                    sqlite_type(field.ty)
                ),
                (),
            )
            .await?;
        }
        let again: &[String] = if plan.reprocess { &read } else { &[] };
        for feed in again {
            start_backfill(&tx, feed).await?;
        }
        put_meta(
            &tx,
            &format!("def:feed:{}", source.id),
            &source.definition(),
        )
        .await?;
        tx.commit().await?;
        if !again.is_empty() {
            info!(
                "source {} changed: reading {} again in the background",
                source.id,
                again.join(", ")
            );
        }
        Ok(())
    }

    /// The feeds of a source that have been read, wholly or in part.
    async fn feeds_read(&self, source: &Source) -> Result<Vec<String>, EngineError> {
        let mut read = vec![];
        for feed in &source.feeds {
            if self.meta(&format!("seq:{feed}")).await?.is_some() {
                read.push(feed.clone());
            }
        }
        Ok(read)
    }

    /// Has a feed read again from its first change, as a job of its own next
    /// to the one that follows the feed, which carries on from where it is.
    /// Rows that did not change cost nothing, so this is how to pick up
    /// documents after a mistake or an outage that lost some, or to refill
    /// what a changed source needs. Returns whether there was anything to
    /// read: a feed that was never read has nothing to catch up on.
    pub async fn reprocess(&self, feed: &str) -> Result<bool, EngineError> {
        let source = self
            .config
            .feed(feed)
            .ok_or_else(|| EngineError::Data(format!("unknown feed {feed}")))?;
        let _guard = self.lock.lock().await;
        if self.meta(&format!("seq:{feed}")).await?.is_none() {
            return Ok(false);
        }
        let tx = self.conn.transaction().await?;
        start_backfill(&tx, &source.id).await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Starts a feed that was never read at `position`, and has what the
    /// source holds already read from the front, in the background, next to
    /// the reader that follows the feed. This is for sources that cannot give
    /// their whole history as changes. Returns false for a feed that was
    /// read before: it carries on from where it was.
    pub async fn begin(&self, feed: &str, position: &str) -> Result<bool, EngineError> {
        if self.config.feed(feed).is_none() {
            return Err(EngineError::Data(format!("unknown feed {feed}")));
        }
        let _guard = self.lock.lock().await;
        if self.meta(&format!("seq:{feed}")).await?.is_some() {
            return Ok(false);
        }
        let tx = self.conn.transaction().await?;
        put_meta(&tx, &format!("seq:{feed}"), position).await?;
        start_backfill(&tx, feed).await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Where the job that reads a feed again is, or `None` when there is none.
    pub async fn backfill(&self, feed: &str) -> Result<Option<String>, EngineError> {
        let _guard = self.lock.lock().await;
        self.meta(&format!("backfill:{feed}")).await
    }

    /// Ends the job that reads a feed again, after it has read to the end.
    /// A stored row of a document the job did not see, and the feed's own
    /// reader did not apply meanwhile, is of a document that is not in the
    /// feed any more: it was purged, which leaves no change to read. Those
    /// rows are removed, and the number of them is returned.
    pub async fn finish_backfill(&self, feed: &str) -> Result<usize, EngineError> {
        let position = self
            .backfill(feed)
            .await?
            .ok_or_else(|| EngineError::Data(format!("feed {feed} has no backfill")))?;
        // They are applied as deletions of documents of any revision. A
        // change the feed's own reader made to one of them in the meantime
        // is newer than that, and is kept. They are read a page at a time, so
        // that a big purge is never all in memory, and each page is applied
        // before the next is read. A purged id counts as seen from then on.
        let mut purged = 0;
        for source in self.config.sources_of(feed) {
            let mut after: Option<String> = None;
            loop {
                let ids = self.unseen(feed, source, after.as_deref()).await?;
                let Some(last) = ids.last() else { break };
                after = Some(last.clone());
                purged += ids.len();
                let changes = ids
                    .iter()
                    .map(|id| DocChange {
                        id: id.clone(),
                        rev: "0-purged".into(),
                        deleted: true,
                        doc: serde_json::json!({"_id": id, "_deleted": true}),
                    })
                    .collect();
                let batch = Batch {
                    seq: position.clone(),
                    changes,
                };
                self.apply(feed, &batch, Pass::Backfill).await?;
            }
        }
        let _guard = self.lock.lock().await;
        let tx = self.conn.transaction().await?;
        tx.execute(
            "DELETE FROM meta WHERE key = ?1",
            params![format!("backfill:{feed}")],
        )
        .await?;
        tx.execute("DELETE FROM live WHERE feed = ?1", params![feed])
            .await?;
        tx.commit().await?;
        Ok(purged)
    }

    /// The next page of the ids of the stored rows of a source that no change
    /// was read for while the feed's job ran, in order, after the id given.
    async fn unseen(
        &self,
        feed: &str,
        source: &Source,
        after: Option<&str>,
    ) -> Result<Vec<String>, EngineError> {
        let _guard = self.lock.lock().await;
        let mine = match source.shared() {
            true => format!("feed = '{feed}' AND "),
            false => String::new(),
        };
        let from = match after {
            Some(_) => "_id > ?2 AND ",
            None => "",
        };
        let sql = format!(
            "SELECT _id FROM {t} WHERE {mine}{from}NOT EXISTS (
                 SELECT 1 FROM live WHERE feed = ?1 AND id = {t}._id)
             ORDER BY _id LIMIT {PURGE_PAGE}",
            t = feed_table(&source.id)
        );
        let mut rows = match after {
            Some(after) => self.conn.query(&sql, params![feed, after]).await?,
            None => self.conn.query(&sql, params![feed]).await?,
        };
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row.get::<String>(0)?);
        }
        Ok(ids)
    }

    /// The two sources of a join view.
    fn sides(&self, view: &View, join: &config::Join) -> (&Source, &Source) {
        let find = |id: &str| self.config.source(id).expect("checked when parsing");
        (find(&view.source), find(&join.source))
    }

    /// Statements that make `_changes` of every row a view's input has now.
    fn stored_rows(&self, view: &View) -> Vec<String> {
        let Some(join) = &view.join else {
            let fields: Vec<&str> = view.input.fields.iter().map(|f| f.name.as_str()).collect();
            return vec![format!(
                "CREATE TEMP TABLE _changes AS SELECT 1 AS _weight, _id, {} FROM {}",
                names(&fields),
                feed_table(&view.input.id)
            )];
        };
        let (left, right) = self.sides(view, join);
        join::all_rows(left, right, join, &view.right_key())
    }

    /// The source position to resume a feed from.
    pub async fn seq(&self, feed: &str) -> Result<Option<String>, EngineError> {
        let _guard = self.lock.lock().await;
        self.meta(&format!("seq:{feed}")).await
    }

    /// The number of the latest batch applied.
    pub async fn batch(&self) -> Result<u64, EngineError> {
        let _guard = self.lock.lock().await;
        Ok(self
            .meta("batch")
            .await?
            .map_or(0, |b| b.parse().unwrap_or(0)))
    }

    /// Applies one batch of changes from a feed to the stored rows and every
    /// view, in a single transaction. Returns the number of the batch.
    pub async fn apply_batch(&self, feed_id: &str, batch: &Batch) -> Result<u64, EngineError> {
        self.apply(feed_id, batch, Pass::Follow).await
    }

    /// Applies a batch read by the job that reads a feed again. It is applied
    /// like any other, except that documents the feed's own reader has
    /// applied since the job began are left alone: the batch may hold an
    /// older revision of them.
    pub async fn apply_backfill(&self, feed_id: &str, batch: &Batch) -> Result<u64, EngineError> {
        self.apply(feed_id, batch, Pass::Backfill).await
    }

    async fn apply(&self, feed_id: &str, batch: &Batch, pass: Pass) -> Result<u64, EngineError> {
        if self.config.feed(feed_id).is_none() {
            return Err(EngineError::Data(format!("unknown feed {feed_id}")));
        }
        let guard = self.lock.lock().await;
        let current: u64 = self
            .meta("batch")
            .await?
            .map_or(0, |b| b.parse().unwrap_or(0));
        let job = format!("backfill:{feed_id}");
        let backfilling = self.meta(&job).await?.is_some();
        if pass == Pass::Backfill && !backfilling {
            return Err(EngineError::Data(format!("feed {feed_id} has no backfill")));
        }
        let position = match pass {
            Pass::Follow => format!("seq:{feed_id}"),
            Pass::Backfill => job,
        };
        if batch.changes.is_empty() {
            self.set_meta(&position, &batch.seq).await?;
            return Ok(current);
        }
        let number = current + 1;

        // Dropping the transaction on any error below rolls everything back.
        let tx = self.conn.transaction().await?;

        tx.execute(
            "CREATE TEMP TABLE _docs (_id TEXT PRIMARY KEY, _deleted INTEGER NOT NULL, doc TEXT NOT NULL, _gen INTEGER NOT NULL)",
            (),
        )
        .await?;
        let insert = tx
            .prepare(
                "INSERT OR REPLACE INTO _docs (_id, _deleted, doc, _gen) VALUES (?1, ?2, ?3, ?4)",
            )
            .await?;
        // A later change to the same document replaces an earlier one.
        for change in &batch.changes {
            insert
                .execute(params![
                    change.id.clone(),
                    change.deleted as i64,
                    change.doc.to_string(),
                    revision_number(&change.rev)
                ])
                .await?;
            insert.reset();
        }
        match pass {
            // Newer than what the batch holds, or the same: already applied.
            Pass::Backfill => {
                // What the job has read counts as seen, for finding what was purged.
                tx.execute(
                    "INSERT INTO live (feed, id, gen) SELECT ?1, _id, -1 FROM _docs WHERE true
                     ON CONFLICT (feed, id) DO NOTHING",
                    params![feed_id],
                )
                .await?;
                tx.execute(
                    "DELETE FROM _docs WHERE EXISTS (
                         SELECT 1 FROM live WHERE feed = ?1 AND id = _docs._id AND gen >= _docs._gen)",
                    params![feed_id],
                )
                .await?;
                if count(&tx, "SELECT COUNT(*) FROM _docs").await? == 0 {
                    tx.execute("DROP TABLE _docs", ()).await?;
                    put_meta(&tx, &position, &batch.seq).await?;
                    tx.commit().await?;
                    return Ok(current);
                }
            }
            // While a job reads the feed again, note what was applied.
            Pass::Follow if backfilling => {
                tx.execute(
                    "INSERT INTO live (feed, id, gen) SELECT ?1, _id, _gen FROM _docs WHERE true
                     ON CONFLICT (feed, id) DO UPDATE SET gen = MAX(gen, EXCLUDED.gen)",
                    params![feed_id],
                )
                .await?;
            }
            Pass::Follow => {}
        }

        for source in self.config.sources_of(feed_id) {
            let fields: Vec<&str> = source.fields.iter().map(|f| f.name.as_str()).collect();
            let columns = names(&fields);
            // The new rows have the same column types as the stored ones, so
            // that an unchanged value compares equal to what was stored.
            let typed: Vec<String> = source
                .fields
                .iter()
                .map(|f| format!("{} {}", quote_ident(&f.name), sqlite_type(f.ty)))
                .collect();
            let shared = source.shared();
            let exprs: Vec<String> = source
                .fields
                .iter()
                .map(|f| match f.name == "feed" && shared {
                    true => format!("'{feed_id}'"),
                    false => format!("({})", f.expr),
                })
                .collect();
            // Rows of other feeds in the same source are not touched.
            let mine = if shared {
                format!(" AND feed = '{feed_id}'")
            } else {
                String::new()
            };
            let matching = source
                .filter
                .as_ref()
                .map_or(String::new(), |f| format!(" AND ({f})"));
            let table = feed_table(&source.id);
            let fail = |statement: &str, e: libsql::Error| {
                EngineError::Data(format!("source {}: {e} (in: {statement})", source.id))
            };
            for statement in [
                format!("CREATE TEMP TABLE _new (_id TEXT, {})", typed.join(", ")),
                format!(
                    "INSERT INTO _new (_id, {columns}) SELECT _id, {} FROM _docs WHERE _deleted = 0{matching}",
                    exprs.join(", ")
                ),
                // Only rows that differ: a document saved again with the same
                // projected values changes nothing, and neither does reading
                // a feed again for the documents it already holds.
                format!(
                    "CREATE TEMP TABLE _old AS
                     SELECT _id, {columns} FROM {table} WHERE _id IN (SELECT _id FROM _docs){mine}"
                ),
                format!(
                    "CREATE TEMP TABLE _changes AS
                     SELECT -1 AS _weight, * FROM (SELECT * FROM _old EXCEPT SELECT _id, {columns} FROM _new)
                     UNION ALL
                     SELECT 1, * FROM (SELECT _id, {columns} FROM _new EXCEPT SELECT * FROM _old)"
                ),
            ] {
                tx.execute(&statement, ())
                    .await
                    .map_err(|e| fail(&statement, e))?;
            }

            // Most batches have nothing for most sources.
            let mut count = tx.query("SELECT COUNT(*) FROM _changes", ()).await?;
            let changed = count
                .next()
                .await?
                .map_or(0, |r| r.get::<i64>(0).unwrap_or(0));
            drop(count);
            if changed > 0 {
                for statement in [
                    format!("DELETE FROM {table} WHERE _id IN (SELECT _id FROM _docs){mine}"),
                    format!("INSERT INTO {table} (_id, {columns}) SELECT _id, {columns} FROM _new"),
                ] {
                    tx.execute(&statement, ())
                        .await
                        .map_err(|e| fail(&statement, e))?;
                }
                for view in self.config.views.iter().filter(|v| reads(v, &source.id)) {
                    match &view.join {
                        None => apply_view(&tx, view, source, Some(number)).await?,
                        Some(join) => {
                            let (left, right) = self.sides(view, join);
                            apply_joined(&tx, view, (left, right, join), &source.id, number)
                                .await?;
                        }
                    }
                }
            }
            for temp in ["_new", "_old", "_changes"] {
                tx.execute(&format!("DROP TABLE {temp}"), ()).await?;
            }
        }
        tx.execute("DROP TABLE _docs", ()).await?;
        for (key, value) in [
            (position, batch.seq.clone()),
            ("batch".to_string(), number.to_string()),
        ] {
            tx.execute(
                "INSERT INTO meta (key, value) VALUES (?1, ?2)
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                params![key, value],
            )
            .await?;
        }
        tx.commit().await?;
        drop(guard);
        self.notify.send_replace(number);
        Ok(number)
    }

    /// Every row of a view as the engine holds it.
    pub async fn view_rows(&self, view: &str) -> Result<Vec<Vec<Value>>, EngineError> {
        let _guard = self.lock.lock().await;
        let view = self.view(view)?;
        let schema = view.schema(&view.input);
        self.rows_of(view, &schema).await
    }

    fn view(&self, name: &str) -> Result<&View, EngineError> {
        self.config
            .views
            .iter()
            .find(|v| v.name == name)
            .ok_or_else(|| EngineError::Data(format!("unknown view {name}")))
    }

    async fn rows_of(
        &self,
        view: &View,
        schema: &ViewSchema,
    ) -> Result<Vec<Vec<Value>>, EngineError> {
        let mut rows = self
            .conn
            .query(
                &format!(
                    "SELECT json_array({}) FROM {}",
                    row_json(&schema.columns),
                    view_table(&view.name)
                ),
                (),
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            out.push(decode_row(&row.get::<String>(0)?)?);
        }
        Ok(out)
    }

    // ---- delivery to sinks ----

    fn sink_views(&self, sink: &str) -> Vec<(&View, ViewSchema)> {
        self.config
            .views
            .iter()
            .filter(|v| v.sinks.iter().any(|s| s == sink))
            .map(|v| (v, v.schema(&v.input)))
            .collect()
    }

    /// Creates the tables a sink needs for its views.
    pub async fn prepare_sink(&self, sink_id: &str, sink: &dyn Sink) -> Result<(), EngineError> {
        for (_, schema) in self.sink_views(sink_id) {
            sink.prepare(&schema).await?;
        }
        Ok(())
    }

    /// Sends a sink everything it is missing. Returns whether it sent anything.
    pub async fn deliver(&self, sink_id: &str, sink: &dyn Sink) -> Result<bool, EngineError> {
        let mut sent = false;
        for (view, schema) in self.sink_views(sink_id) {
            // The sink's own record is the truth about what it holds.
            let mut position = sink.position(&view.name).await?;

            if position < self.pruned(&view.name).await? {
                // The changes it needs are gone, so it gets the whole view.
                let batch = self.snapshot(sink_id, sink, view, &schema).await?;
                if batch > 0 {
                    self.ack(sink_id, &view.name, batch).await?;
                    position = batch;
                    sent = true;
                }
            }
            while let Some((batch, changes)) = self
                .next_outbox(&view.name, position, self.max_rows)
                .await?
            {
                sink.apply(&schema, batch, &changes).await?;
                self.status.sink_sent(sink_id, changes.len());
                self.ack(sink_id, &view.name, batch).await?;
                position = batch;
                sent = true;
            }
        }
        Ok(sent)
    }

    async fn pruned(&self, view: &str) -> Result<u64, EngineError> {
        let _guard = self.lock.lock().await;
        let mut rows = self
            .conn
            .query("SELECT upto FROM pruned WHERE view = ?1", params![view])
            .await?;
        Ok(match rows.next().await? {
            Some(row) => row.get::<i64>(0)? as u64,
            None => 0,
        })
    }

    /// Sends a sink the whole view, a chunk of `max_rows` rows at a time, and
    /// returns the batch the snapshot is of, or 0 if there is nothing yet.
    ///
    /// The rows are exactly those of that batch. They are read in one read
    /// transaction, which sees the state as of its start whatever is written
    /// meanwhile, and the batch number is read in it too. That is needed:
    /// the sink's position becomes that batch, and the batches after it are
    /// sent next, with a row that one adds and a later one removes left out
    /// as a pair. A row that was read into the snapshot after the first of
    /// the two would stay in the sink. It also means the engine's lock is
    /// not held, so ingestion goes on while the sink takes its time.
    ///
    /// A state kept in memory has no second connection, and holds the lock
    /// for the whole of it instead.
    async fn snapshot(
        &self,
        sink_id: &str,
        sink: &dyn Sink,
        view: &View,
        schema: &ViewSchema,
    ) -> Result<u64, EngineError> {
        let batch = match self.reading().await? {
            Some(conn) => {
                let tx = conn.transaction().await?;
                self.send_snapshot(&tx, sink_id, sink, view, schema).await?
            }
            None => {
                let _guard = self.lock.lock().await;
                self.send_snapshot(&self.conn, sink_id, sink, view, schema)
                    .await?
            }
        };
        if batch > 0 {
            // The position is recorded last, so a snapshot that was cut short
            // is sent again from the start.
            sink.apply(schema, batch, &[]).await?;
        }
        Ok(batch)
    }

    async fn send_snapshot(
        &self,
        conn: &Connection,
        sink_id: &str,
        sink: &dyn Sink,
        view: &View,
        schema: &ViewSchema,
    ) -> Result<u64, EngineError> {
        let batch = meta_on(conn, "batch")
            .await?
            .map_or(0, |b| b.parse().unwrap_or(0));
        if batch == 0 {
            return Ok(0);
        }
        let (mut after, started, mut warned) = (0, std::time::Instant::now(), false);
        loop {
            // The read transaction keeps the write-ahead log from being reset
            // for as long as it lasts, so the log grows with what is written
            // meanwhile.
            if !warned && started.elapsed() > LONG_SNAPSHOT {
                warned = true;
                log::warn!(
                    "sink {sink_id}: a snapshot of {} has run for {:?}, and the state's \
                     write-ahead log grows until it is done; is the sink slow?",
                    view.name,
                    started.elapsed()
                );
            }
            let (rows, last) = rows_after(conn, view, schema, after, self.max_rows).await?;
            if rows.is_empty() {
                break;
            }
            let changes: Vec<Change> = rows.into_iter().map(Change::Insert).collect();
            sink.apply_part(schema, &changes).await?;
            self.status.sink_sent(sink_id, changes.len());
            after = last;
        }
        Ok(batch)
    }

    /// The oldest batch of a view's outbox after `position`, as changes.
    /// The outbox of a view after `position`, as one set of changes. Takes
    /// whole batches in order until about `max_rows` rows are collected, and
    /// returns the number of the last one. A row that one batch adds and a
    /// later one removes (or the other way round) is left out, so the sink
    /// does the work of the result rather than of every step.
    async fn next_outbox(
        &self,
        view: &str,
        position: u64,
        max_rows: usize,
    ) -> Result<Option<(u64, Vec<Change>)>, EngineError> {
        let _guard = self.lock.lock().await;
        let mut counts = self
            .conn
            .query(
                "SELECT batch, COUNT(*) FROM outbox WHERE view = ?1 AND batch > ?2
                 GROUP BY batch ORDER BY batch",
                params![view, position as i64],
            )
            .await?;
        let (mut last, mut total) = (0, 0usize);
        while let Some(row) = counts.next().await? {
            if last > 0 && total >= max_rows {
                break;
            }
            last = row.get::<i64>(0)? as u64;
            total += row.get::<i64>(1)? as usize;
        }
        if last == 0 {
            return Ok(None);
        }
        // A batch can hold a row added and then removed again (a join view is
        // written in two passes), so the rows are added up, whole, even when
        // there is only one batch.
        let mut rows = self
            .conn
            .query(
                "SELECT SUM(op), row FROM outbox
                 WHERE view = ?1 AND batch > ?2 AND batch <= ?3
                 GROUP BY row HAVING SUM(op) <> 0",
                params![view, position as i64, last as i64],
            )
            .await?;
        let mut changes = Vec::new();
        while let Some(row) = rows.next().await? {
            let values = decode_row(&row.get::<String>(1)?)?;
            changes.push(match row.get::<i64>(0)? {
                n if n < 0 => Change::Delete(values),
                _ => Change::Insert(values),
            });
        }
        Ok(Some((last, changes)))
    }

    /// Records that a sink has a view up to `batch`, and drops outbox rows
    /// that every sink of the view has.
    async fn ack(&self, sink: &str, view: &str, batch: u64) -> Result<(), EngineError> {
        let _guard = self.lock.lock().await;
        self.conn
            .execute(
                "INSERT INTO acks (sink, view, batch) VALUES (?1, ?2, ?3)
                 ON CONFLICT (sink, view) DO UPDATE SET batch = EXCLUDED.batch",
                params![sink, view, batch as i64],
            )
            .await?;
        let mut lowest = u64::MAX;
        for sink in &self.view(view)?.sinks {
            let mut rows = self
                .conn
                .query(
                    "SELECT batch FROM acks WHERE sink = ?1 AND view = ?2",
                    params![sink.clone(), view],
                )
                .await?;
            let acked = match rows.next().await? {
                Some(row) => row.get::<i64>(0)? as u64,
                None => 0,
            };
            lowest = lowest.min(acked);
        }
        if lowest == u64::MAX {
            return Ok(());
        }
        self.conn
            .execute(
                "DELETE FROM outbox WHERE view = ?1 AND batch <= ?2",
                params![view, lowest as i64],
            )
            .await?;
        self.conn
            .execute(
                "INSERT INTO pruned (view, upto) VALUES (?1, ?2)
                 ON CONFLICT (view) DO UPDATE SET upto = MAX(upto, EXCLUDED.upto)",
                params![view, lowest as i64],
            )
            .await?;
        Ok(())
    }

    /// How much is stored and what each sink is owed, for the metrics.
    ///
    /// Counting the rows of a big view takes a while, so with a file for a
    /// state it is done on a connection of its own, in one read transaction
    /// that sees the state as of its start. The engine's lock is not taken.
    pub async fn metrics(&self) -> Result<Metrics, EngineError> {
        match self.reading().await? {
            Some(conn) => {
                let tx = conn.transaction().await?;
                self.measure(&tx).await
            }
            None => {
                let _guard = self.lock.lock().await;
                self.measure(&self.conn).await
            }
        }
    }

    /// A connection of its own for reading, or `None` for a state kept in
    /// memory.
    async fn reading(&self) -> Result<Option<Connection>, EngineError> {
        let Some(db) = &self.reads else {
            return Ok(None);
        };
        let conn = db.connect()?;
        // Not every reader gets in at once while the file is checkpointed.
        conn.query("PRAGMA busy_timeout = 5000", ()).await?;
        Ok(Some(conn))
    }

    async fn measure(&self, conn: &Connection) -> Result<Metrics, EngineError> {
        let mut metrics = Metrics {
            batch: meta_on(conn, "batch")
                .await?
                .map_or(0, |b| b.parse().unwrap_or(0)),
            ..Metrics::default()
        };
        for source in &self.config.sources {
            let sql = format!("SELECT COUNT(*) FROM {}", feed_table(&source.id));
            let rows = count(conn, &sql).await?;
            metrics.sources.push((source.id.clone(), rows as u64));
        }
        for view in &self.config.views {
            let table = view_table(&view.name);
            let rows = count(conn, &format!("SELECT COUNT(*) FROM {table}")).await? as u64;
            let (_, queued) = outbox_after(conn, &view.name, 0).await?;
            metrics.views.push((view.name.clone(), rows));
            metrics.outbox.push((view.name.clone(), queued));
            for sink in &view.sinks {
                let acked = acked_on(conn, sink, &view.name).await?;
                let pruned = pruned_on(conn, &view.name).await?;
                let (batches, changes) = outbox_after(conn, &view.name, acked).await?;
                // Changes it needs were dropped, so it gets the whole view.
                let rows = if acked < pruned { rows } else { changes };
                metrics.owed.push(Owed {
                    sink: sink.clone(),
                    view: view.name.clone(),
                    batches,
                    rows,
                });
            }
        }
        Ok(metrics)
    }

    /// How many rows wait in the outbox, for diagnosis and tests.
    pub async fn outbox_len(&self) -> Result<u64, EngineError> {
        let _guard = self.lock.lock().await;
        let mut rows = self.conn.query("SELECT COUNT(*) FROM outbox", ()).await?;
        Ok(rows
            .next()
            .await?
            .map_or(0, |r| r.get::<i64>(0).unwrap_or(0) as u64))
    }

    /// Delivers to a sink in the background, whenever a batch is applied.
    /// Failures are retried with a growing pause.
    pub fn spawn_delivery(
        self: &Arc<Self>,
        sink_id: String,
        sink: Arc<dyn Sink>,
    ) -> JoinHandle<()> {
        let engine = self.clone();
        let mut batches = self.notify.subscribe();
        tokio::spawn(async move {
            // Says so if the worker ends, by returning or by a panic.
            let _ending = Ending {
                status: engine.status.clone(),
                sink: sink_id.clone(),
            };
            let (initial, max) = engine.retry;
            let mut pause = initial;
            while let Err(error) = engine.prepare_sink(&sink_id, &*sink).await {
                engine.status.sink_failed(&sink_id);
                log::error!("sink {sink_id}: cannot prepare, retrying in {pause:?}: {error}");
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(max);
            }
            pause = initial;
            loop {
                // Mark the current batch as seen before looking for work, so
                // that a batch applied meanwhile wakes the wait below.
                batches.borrow_and_update();
                match engine.deliver(&sink_id, &*sink).await {
                    Ok(_) => {
                        engine.status.sink_current(&sink_id);
                        pause = initial;
                        if batches.changed().await.is_err() {
                            return;
                        }
                    }
                    Err(error) => {
                        engine.status.sink_failed(&sink_id);
                        log::warn!(
                            "sink {sink_id}: delivery failed, retrying in {pause:?}: {error}"
                        );
                        tokio::time::sleep(pause).await;
                        pause = (pause * 2).min(max);
                    }
                }
            }
        })
    }
}

/// Marks a sink's worker as stopped when it is dropped.
struct Ending {
    status: Arc<Status>,
    sink: String,
}

impl Drop for Ending {
    fn drop(&mut self) {
        self.status.sink_stopped(&self.sink);
    }
}

/// How much the engine holds, for the metrics.
#[derive(Debug, Default)]
pub struct Metrics {
    /// The number of the latest batch.
    pub batch: u64,
    /// Rows stored per source.
    pub sources: Vec<(String, u64)>,
    /// Rows per view.
    pub views: Vec<(String, u64)>,
    /// Rows waiting in the outbox per view, for any sink.
    pub outbox: Vec<(String, u64)>,
    /// What each sink is owed for each of its views.
    pub owed: Vec<Owed>,
}

#[derive(Debug, PartialEq)]
pub struct Owed {
    pub sink: String,
    pub view: String,
    /// Batches with changes to this view that the sink has not taken.
    pub batches: u64,
    /// Changed rows in them, or all the rows of the view when the sink has to start again.
    pub rows: u64,
}

fn decode_row(text: &str) -> Result<Vec<Value>, EngineError> {
    let bad = || EngineError::Data(format!("bad row {text}"));
    let json: serde_json::Value = serde_json::from_str(text).map_err(|_| bad())?;
    // Taken apart, so that a string moves into its value and is not copied.
    let serde_json::Value::Array(items) = json else {
        return Err(bad());
    };
    items
        .into_iter()
        .map(|v| match v {
            serde_json::Value::Null => Ok(Value::Null),
            serde_json::Value::Bool(b) => Ok(Value::Boolean(b)),
            serde_json::Value::Number(n) => Ok(n
                .as_i64()
                .map(Value::Integer)
                .unwrap_or_else(|| Value::Real(n.as_f64().unwrap_or(f64::NAN)))),
            serde_json::Value::String(s) => Ok(Value::Text(s)),
            _ => Err(bad()),
        })
        .collect()
}

async fn create_view_table(
    conn: &Connection,
    view: &View,
    source: &Source,
) -> Result<(), EngineError> {
    let schema = view.schema(source);
    let mut columns: Vec<String> = schema
        .columns
        .iter()
        .map(|c| {
            let not_null = match view.kind {
                ViewKind::Copy { .. } if schema.key.contains(&c.name) => " NOT NULL",
                _ => "",
            };
            format!("{} {}{}", quote_ident(&c.name), sqlite_type(c.ty), not_null)
        })
        .collect();
    let mut extra = Vec::new();
    if let ViewKind::Aggregate {
        group_by,
        aggregates,
    } = &view.kind
    {
        columns.extend(aggregate::hidden_columns(aggregates));
        extra = aggregate::value_tables(&view.name, group_by, aggregates);
        if aggregate::extremes(aggregates).next().is_some() {
            extra.extend(aggregate::group_indexes(
                &view.name,
                &feed_table(&source.id),
                group_by,
                aggregates,
            ));
        }
    }
    let table = view_table(&view.name);
    let key: Vec<&str> = schema.key.iter().map(String::as_str).collect();
    for statement in extra {
        conn.execute(&statement, ()).await?;
    }
    // A unique index, not a primary key, because group keys may be NULL.
    conn.execute(
        &format!(
            "CREATE TABLE IF NOT EXISTS {table} ({})",
            columns.join(", ")
        ),
        (),
    )
    .await?;
    conn.execute(
        &format!(
            "CREATE UNIQUE INDEX IF NOT EXISTS {} ON {table} ({})",
            quote_ident(&format!("v_{}__key", view.name)),
            names(&key)
        ),
        (),
    )
    .await?;
    Ok(())
}

async fn put_meta(conn: &Connection, key: &str, value: &str) -> Result<(), EngineError> {
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?1, ?2)
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        params![key, value],
    )
    .await?;
    Ok(())
}

/// The next chunk of a view's rows, after the row with this rowid, and the
/// rowid of the last of them.
async fn rows_after(
    conn: &Connection,
    view: &View,
    schema: &ViewSchema,
    after: i64,
    limit: usize,
) -> Result<(Vec<Vec<Value>>, i64), EngineError> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT rowid, json_array({}) FROM {} WHERE rowid > ?1 ORDER BY rowid LIMIT ?2",
                row_json(&schema.columns),
                view_table(&view.name)
            ),
            params![after, limit as i64],
        )
        .await?;
    let (mut out, mut last) = (Vec::new(), after);
    while let Some(row) = rows.next().await? {
        last = row.get::<i64>(0)?;
        out.push(decode_row(&row.get::<String>(1)?)?);
    }
    Ok((out, last))
}

async fn meta_on(conn: &Connection, key: &str) -> Result<Option<String>, EngineError> {
    let mut rows = conn
        .query("SELECT value FROM meta WHERE key = ?1", params![key])
        .await?;
    Ok(match rows.next().await? {
        Some(row) => Some(row.get(0)?),
        None => None,
    })
}

async fn acked_on(conn: &Connection, sink: &str, view: &str) -> Result<u64, EngineError> {
    let mut rows = conn
        .query(
            "SELECT batch FROM acks WHERE sink = ?1 AND view = ?2",
            params![sink, view],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.get::<i64>(0)? as u64,
        None => 0,
    })
}

async fn pruned_on(conn: &Connection, view: &str) -> Result<u64, EngineError> {
    let mut rows = conn
        .query("SELECT upto FROM pruned WHERE view = ?1", params![view])
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.get::<i64>(0)? as u64,
        None => 0,
    })
}

/// The batches of a view's outbox after `batch`, and their rows.
async fn outbox_after(
    conn: &Connection,
    view: &str,
    batch: u64,
) -> Result<(u64, u64), EngineError> {
    let mut rows = conn
        .query(
            "SELECT COUNT(DISTINCT batch), COUNT(*) FROM outbox WHERE view = ?1 AND batch > ?2",
            params![view, batch as i64],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => (row.get::<i64>(0)? as u64, row.get::<i64>(1)? as u64),
        None => (0, 0),
    })
}

/// The number a query that counts rows gives. The query is finished when
/// this returns, so that the tables it read can be changed.
async fn count(conn: &Connection, sql: &str) -> Result<i64, EngineError> {
    let mut rows = conn.query(sql, ()).await?;
    let found = rows.next().await?;
    Ok(found.map_or(0, |r| r.get::<i64>(0).unwrap_or(0)))
}

/// Which reader a batch comes from.
#[derive(Clone, Copy, PartialEq)]
enum Pass {
    /// The one that follows the feed.
    Follow,
    /// The job that reads it again from the start.
    Backfill,
}

/// The number at the front of a revision, `3` for `3-a1b2`. A later
/// revision of a document has a bigger one.
fn revision_number(rev: &str) -> i64 {
    rev.split('-')
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// Takes a column out of a table, with the indexes that include it. Does
/// nothing if there is no such column.
async fn drop_column(conn: &Connection, table: &str, column: &str) -> Result<(), EngineError> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2",
            params![table, column],
        )
        .await?;
    if rows.next().await?.is_none() {
        return Ok(());
    }
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT il.name FROM pragma_index_list(?1) il
             WHERE il.origin = 'c'
               AND EXISTS (SELECT 1 FROM pragma_index_info(il.name) ii WHERE ii.name = ?2)",
            params![table, column],
        )
        .await?;
    let mut indexes = vec![];
    while let Some(row) = rows.next().await? {
        indexes.push(row.get::<String>(0)?);
    }
    drop(rows);
    for index in indexes {
        conn.execute(&format!("DROP INDEX {}", quote_ident(&index)), ())
            .await?;
    }
    conn.execute(
        &format!(
            "ALTER TABLE {} DROP COLUMN {}",
            quote_ident(table),
            quote_ident(column)
        ),
        (),
    )
    .await?;
    Ok(())
}

/// Starts the job that reads a feed again from its first change. What the
/// feed's own reader noted for an earlier job is dropped: it was applied
/// under the definitions of the time, and has to be read again under these.
async fn start_backfill(conn: &Connection, feed: &str) -> Result<(), EngineError> {
    conn.execute("DELETE FROM live WHERE feed = ?1", params![feed])
        .await?;
    put_meta(conn, &format!("backfill:{feed}"), "0").await
}

/// The statement that creates the table of a source under a name.
fn create_table(source: &Source, name: &str) -> String {
    let fields: Vec<String> = source
        .fields
        .iter()
        .map(|f| format!("{} {}", quote_ident(&f.name), sqlite_type(f.ty)))
        .collect();
    let key = if source.shared() {
        "(feed, _id)"
    } else {
        "(_id)"
    };
    format!(
        "CREATE TABLE IF NOT EXISTS {name} (_id TEXT NOT NULL, {}, PRIMARY KEY {key})",
        fields.join(", ")
    )
}

/// Whether a stored view definition is the one the config gives now.
/// Older state also had the source's fields in it, which are ignored.
fn same_view(stored: &str, current: &str) -> bool {
    let parse = |text: &str| serde_json::from_str::<serde_json::Value>(text).ok();
    let (Some(mut stored), Some(current)) = (parse(stored), parse(current)) else {
        return false;
    };
    if let Some(object) = stored.as_object_mut() {
        object.remove("feed");
    }
    stored == current
}

/// The columns in a stored definition of a copy view.
fn stored_columns(definition: &str) -> Vec<String> {
    serde_json::from_str::<serde_json::Value>(definition)
        .ok()
        .and_then(|d| serde_json::from_value(d["kind"]["columns"].clone()).ok())
        .unwrap_or_default()
}

/// The columns a copy view gained, if that is all that changed about it.
fn added_columns(stored: &str, current: &str) -> Option<Vec<String>> {
    let before = stored_columns(stored);
    let after = stored_columns(current);
    let added = after.strip_prefix(before.as_slice())?.to_vec();
    if before.is_empty() || added.is_empty() {
        return None;
    }
    let mut widened: serde_json::Value = serde_json::from_str(stored).ok()?;
    widened["kind"]["columns"] = after.into();
    same_view(&widened.to_string(), current).then_some(added)
}

/// Whether the changes of a source reach the view: it reads the source, or
/// joins it.
/// Whether a view may use a field of a source: its definition has the name
/// of the field, or of the field as a right side of a join, as a word. It
/// can say yes for a name that only looks like it, and never no for a use.
fn mentions(view: &View, source: &str, field: &str) -> bool {
    let right = format!("{source}__{field}");
    view.definition()
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .any(|word| word == field || word == right || word.ends_with(&format!("__{field}")))
}

fn reads(view: &View, source: &str) -> bool {
    view.source == source || view.join.as_ref().is_some_and(|j| j.source == source)
}

/// Folds the changes of one side of a join into a view. They are turned into
/// changes of the joined rows first, which stand in for `_changes` meanwhile.
async fn apply_joined(
    conn: &Connection,
    view: &View,
    (left, right, join): (&Source, &Source, &config::Join),
    changed: &str,
    batch: u64,
) -> Result<(), EngineError> {
    let statements = match changed == left.id {
        true => join::from_left(left, right, join, &view.right_key()),
        false => join::from_right(left, right, join, &view.right_key()),
    };
    conn.execute("ALTER TABLE _changes RENAME TO _side", ())
        .await?;
    for statement in statements {
        run(conn, view, &statement).await?;
    }
    apply_view(conn, view, &view.input, Some(batch)).await?;
    conn.execute("DROP TABLE _changes", ()).await?;
    conn.execute("ALTER TABLE _side RENAME TO _changes", ())
        .await?;
    Ok(())
}

/// Folds `_changes` (weight -1 for old rows, +1 for new ones) into a view,
/// and records the output rows that changed. `batch` is `None` when filling a
/// new view, which has no outbox: its sinks start from a snapshot.
async fn apply_view(
    conn: &Connection,
    view: &View,
    source: &Source,
    batch: Option<u64>,
) -> Result<(), EngineError> {
    let schema = view.schema(source);
    let table = view_table(&view.name);
    let columns: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    let all = names(&columns);
    let row = row_json(&schema.columns);

    let (deleted, inserted) = match &view.kind {
        ViewKind::Copy { key, .. } => {
            let key = names(&key.iter().map(String::as_str).collect::<Vec<_>>());
            for statement in [
                format!(
                    "CREATE TEMP TABLE _vold AS SELECT {all} FROM _changes WHERE _weight < 0
                     EXCEPT SELECT {all} FROM _changes WHERE _weight > 0"
                ),
                format!(
                    "CREATE TEMP TABLE _vnew AS SELECT {all} FROM _changes WHERE _weight > 0
                     EXCEPT SELECT {all} FROM _changes WHERE _weight < 0"
                ),
                format!("DELETE FROM {table} WHERE ({key}) IN (SELECT {key} FROM _vold)"),
                format!("INSERT INTO {table} ({all}) SELECT {all} FROM _vnew"),
            ] {
                run(conn, view, &statement).await?;
            }
            ("_vold".to_string(), "_vnew".to_string())
        }
        ViewKind::Aggregate {
            group_by,
            aggregates,
        } => {
            for step in aggregate::maintain(
                &view.name,
                &feed_table(&source.id),
                &columns,
                group_by,
                aggregates,
            ) {
                match step {
                    aggregate::Step::Sql(statement) => run(conn, view, &statement).await?,
                    aggregate::Step::Reread(reread) => read_again(conn, view, &reread).await?,
                }
            }
            (
                "(SELECT * FROM _vold EXCEPT SELECT * FROM _vnew)".to_string(),
                "(SELECT * FROM _vnew EXCEPT SELECT * FROM _vold)".to_string(),
            )
        }
    };

    match batch {
        Some(number) if !view.sinks.is_empty() => {
            for (op, source) in [(-1, &deleted), (1, &inserted)] {
                conn.execute(
                    &format!(
                        "INSERT INTO outbox (view, batch, op, row)
                         SELECT ?1, ?2, ?3, json_array({row}) FROM {source}"
                    ),
                    params![view.name.clone(), number as i64, op],
                )
                .await?;
            }
        }
        Some(number) => {
            // Nobody receives this view, so there is nothing to keep.
            conn.execute(
                "INSERT INTO pruned (view, upto) VALUES (?1, ?2)
                 ON CONFLICT (view) DO UPDATE SET upto = EXCLUDED.upto",
                params![view.name.clone(), number as i64],
            )
            .await?;
        }
        None => {}
    }
    conn.execute("DROP TABLE _vold", ()).await?;
    conn.execute("DROP TABLE _vnew", ()).await?;
    Ok(())
}

/// Reads an extreme again for each group that lost it, one group at a time.
async fn read_again(
    conn: &Connection,
    view: &View,
    reread: &aggregate::Reread,
) -> Result<(), EngineError> {
    let failed = |e: libsql::Error| EngineError::Data(format!("view {}: {e}", view.name));
    let mut rows = conn.query(&reread.hits, ()).await.map_err(failed)?;
    let mut groups: Vec<(i64, Vec<libsql::Value>)> = Vec::new();
    while let Some(row) = rows.next().await.map_err(failed)? {
        let rowid = row.get::<i64>(0).map_err(failed)?;
        let values = (1..row.column_count())
            .map(|i| row.get_value(i))
            .collect::<Result<_, _>>()
            .map_err(failed)?;
        groups.push((rowid, values));
    }
    drop(rows);
    let update = conn.prepare(&reread.update).await.map_err(failed)?;
    for (rowid, mut values) in groups {
        values.push(libsql::Value::Integer(rowid));
        update
            .execute(libsql::params_from_iter(values))
            .await
            .map_err(failed)?;
        update.reset();
    }
    Ok(())
}

async fn run(conn: &Connection, view: &View, statement: &str) -> Result<(), EngineError> {
    conn.execute(statement, ())
        .await
        .map_err(|e| EngineError::Data(format!("view {}: {e} (in: {statement})", view.name)))?;
    Ok(())
}

#[cfg(test)]
mod join_tests;
#[cfg(test)]
mod tests;
