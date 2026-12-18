//! Reads changes, with their documents, from a Postgres table that keeps one
//! JSON document in each row.
//!
//! The table is followed through logical decoding: a replication slot and a
//! publication of c2s's own, read over an ordinary connection with the
//! slot's SQL functions, so no replication connection is needed. The slot
//! keeps the server's log from where c2s last confirmed, which makes it safe
//! to stop c2s, and means a c2s that stays away for good must have its slot
//! dropped. A table that already has rows is read from the front by id, as
//! a job next to the slot.
//!
//! A change gets the log position it was made at in place of a revision.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use c2s_core::{quote_ident, Batch, Connection, DocChange, Status};
use c2s_source::Timing;
use log::{error, warn};
use serde_json::{Map, Value};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_postgres::types::ToSql;
use tokio_postgres::Client;

mod contain;
mod lsn;
mod pgoutput;

use pgoutput::{Cell, Message, Tuple};

#[derive(Debug)]
pub enum Error {
    /// The server did not answer, or answered with an error.
    Postgres(String),
    /// The table or the stream is not what this reader needs.
    Data(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Postgres(m) => write!(f, "postgres: {m}"),
            Error::Data(m) => write!(f, "{m}"),
        }
    }
}

impl std::error::Error for Error {}

fn backend(error: tokio_postgres::Error) -> Error {
    match error.as_db_error() {
        Some(db) => Error::Postgres(format!("{}: {}", db.code().code(), db.message())),
        None => Error::Postgres(error.to_string()),
    }
}

/// Which table to read, and from which columns.
#[derive(Clone, Debug)]
pub struct Table {
    /// `name` or `schema.name`.
    pub name: String,
    pub id_column: String,
    /// The `jsonb` column that holds the document.
    pub doc_column: String,
    /// The name of the replication slot and of the publication.
    pub slot: String,
}

impl Table {
    /// The table's name as SQL, with a schema when it was given one.
    fn sql_name(&self) -> String {
        match self.name.split_once('.') {
            Some((schema, name)) => format!("{}.{}", quote_ident(schema), quote_ident(name)),
            None => quote_ident(&self.name),
        }
    }
}

pub struct PostgresSource {
    client: Shared,
    confirmer: Confirmer,
    connection: Connection,
    table: Table,
    /// The type of the id column, as SQL, for comparing ids by what they are.
    id_type: String,
    filter: Value,
    limit: u32,
    timing: Timing,
    report: Option<(Arc<Status>, String)>,
}

impl fmt::Debug for PostgresSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresSource")
            .field("table", &self.table.name)
            .finish()
    }
}

async fn open(connection: &Connection) -> Result<Arc<Client>, Error> {
    c2s_sink_postgres::open(connection)
        .await
        .map(Arc::new)
        .map_err(|e| Error::Postgres(e.to_string()))
}

type Param<'a> = &'a (dyn ToSql + Sync);

/// The connection, which the reader and the `Confirmer` both use, and which
/// is swapped for a fresh one when it fails.
type Shared = Arc<Mutex<Arc<Client>>>;

/// The most rows one request for changes asks the server for. If all of that
/// is already stored, the answer is empty, and the idle reader then confirms
/// the position, which moves the slot past those rows for the next request.
const MAX_PEEK: i32 = 1 << 20;

impl PostgresSource {
    /// `selector` is a JSON object that wanted documents contain, such as
    /// `{"kind": "order"}`. `{}` wants all of them.
    pub async fn connect(
        connection: &Connection,
        table: Table,
        selector: &str,
    ) -> Result<Self, Error> {
        let filter: Value = serde_json::from_str(selector)
            .map_err(|e| Error::Data(format!("selector is not valid JSON: {e}")))?;
        if !filter.is_object() {
            return Err(Error::Data("selector must be a JSON object".into()));
        }
        let client = open(connection).await?;
        let id_type = check(&client, &table).await?;
        let client: Shared = Arc::new(Mutex::new(client));
        Ok(Self {
            confirmer: Confirmer::new(client.clone(), &table.slot),
            client,
            connection: connection.clone(),
            table,
            id_type,
            filter,
            limit: 256,
            timing: Timing::default(),
            report: None,
        })
    }

    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = limit;
        self
    }

    pub fn timing(mut self, timing: Timing) -> Self {
        self.timing = timing;
        self
    }

    pub fn report(mut self, status: Arc<Status>, feed: &str) -> Self {
        self.report = Some((status, feed.to_string()));
        self
    }

    fn answered(&self) {
        if let Some((status, feed)) = &self.report {
            status.feed_polled(feed, None);
        }
    }

    fn failed(&self) {
        if let Some((status, feed)) = &self.report {
            status.feed_failed(feed);
        }
    }

    fn client(&self) -> Arc<Client> {
        self.client.lock().unwrap().clone()
    }

    /// What tells the server that a position is stored, so it can let go of
    /// the log before it. The reader runs ahead of the engine, so it cannot
    /// say so itself: a position confirmed before the engine stored it is lost
    /// if the process stops.
    pub fn confirmer(&self) -> Confirmer {
        self.confirmer.clone()
    }

    /// Opens the connection again, reading the address and credentials
    /// again. If that fails the old one stays.
    async fn reload(&self) {
        match open(&self.connection).await {
            Ok(fresh) => *self.client.lock().unwrap() = fresh,
            Err(e) => warn!("cannot connect again, keeping the old connection: {e}"),
        }
    }

    /// Starts following a table that was never read: from now. A publication
    /// and a slot are made for it, and one left from before is replaced. What
    /// the table holds already is read from the front by a job of its own.
    pub async fn first_position(&self) -> Result<String, Error> {
        let client = self.client();
        let slot = &self.table.slot;
        let name: &str = slot;
        self.publish(&client).await?;
        client
            .query(
                "SELECT pg_drop_replication_slot($1::name)
                 FROM pg_replication_slots WHERE slot_name = $1",
                &[&name],
            )
            .await
            .map_err(backend)?;
        let made = client
            .query_one(
                "SELECT lsn::text FROM pg_create_logical_replication_slot($1::name, 'pgoutput')",
                &[&name],
            )
            .await
            .map_err(backend)?;
        Ok(made.get(0))
    }

    /// Makes sure the publication has this table and no other. One left from
    /// a feed that read another table is replaced, as the slot is.
    async fn publish(&self, client: &Client) -> Result<(), Error> {
        let name: &str = &self.table.slot;
        let table = self.table.sql_name();
        let wanted = client
            .query_one(
                "SELECT n.nspname::text, c.relname::text FROM pg_class c
                 JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = $1::text::regclass",
                &[&table],
            )
            .await
            .map_err(backend)?;
        let wanted: (String, String) = (wanted.get(0), wanted.get(1));
        let exists = client
            .query_opt("SELECT 1 FROM pg_publication WHERE pubname = $1", &[&name])
            .await
            .map_err(backend)?
            .is_some();
        if exists {
            let published = client
                .query(
                    "SELECT schemaname::text, tablename::text FROM pg_publication_tables
                     WHERE pubname = $1",
                    &[&name],
                )
                .await
                .map_err(backend)?;
            let published: Vec<(String, String)> =
                published.iter().map(|r| (r.get(0), r.get(1))).collect();
            if published == [wanted] {
                return Ok(());
            }
            let drop = format!("DROP PUBLICATION {}", quote_ident(name));
            client.batch_execute(&drop).await.map_err(backend)?;
        }
        let make = format!("CREATE PUBLICATION {} FOR TABLE {table}", quote_ident(name));
        client.batch_execute(&make).await.map_err(backend)
    }

    /// The changes after `since`, a log position. Returns what the table's
    /// transactions after it did, whole transactions at a time, and the
    /// position to continue from. Without a long poll to lean on, an empty
    /// answer comes at once.
    ///
    /// Nothing is confirmed to the server here, so it hands out again what
    /// the engine has not stored yet. Transactions that end at or before
    /// `since` are skipped, since the caller has them.
    pub async fn changes(&self, since: &str) -> Result<Batch, Error> {
        let since_lsn = lsn::parse(since)
            .ok_or_else(|| Error::Data(format!("position {since:?} is not a log position")))?;
        let client = self.client();
        let slot: &str = &self.table.slot;
        let horizon: String = client
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await
            .map_err(backend)?
            .get(0);
        // The server counts what it sends again too. If all of an answer is
        // skipped, ask for more.
        let mut limit = self.limit as i32;
        let (changes, end, seen) = loop {
            let rows = client
                .query(
                    "SELECT lsn::text, data FROM pg_logical_slot_peek_binary_changes(
                         $1::name, NULL, $2::int, 'proto_version', '1', 'publication_names', $3::text)",
                    &[&slot, &limit, &slot],
                )
                .await
                .map_err(backend)?;
            let (changes, end) = self.read(&client, &rows, since_lsn).await?;
            let all = (rows.len() as i32) < limit || limit >= MAX_PEEK;
            if end.is_some() || all {
                break (changes, end, !rows.is_empty());
            }
            limit = limit.saturating_mul(2).min(MAX_PEEK);
        };
        let seq = match end {
            Some(end) => lsn::format(end),
            // Nothing in the table changed: the log moved on without it.
            None if !seen && lsn::parse(&horizon).is_some_and(|h| h > since_lsn) => horizon,
            None => since.to_string(),
        };
        self.answered();
        Ok(Batch { seq, changes })
    }

    /// What the rows of the stream say, for the transactions that end after
    /// `since`, and where the last of them ends.
    async fn read(
        &self,
        client: &Client,
        rows: &[tokio_postgres::Row],
        since: u64,
    ) -> Result<(Vec<DocChange>, Option<u64>), Error> {
        let mut relations: HashMap<u32, Columns> = HashMap::new();
        let mut changes = vec![];
        let mut end = None;
        // The changes of the transaction being read, kept until it ends.
        let mut txn = vec![];
        let mut truncated = false;
        for row in rows {
            let at: String = row.get(0);
            let data: Vec<u8> = row.get(1);
            let at = lsn::parse(&at).unwrap_or(0);
            match pgoutput::decode(&data).map_err(Error::Data)? {
                Message::Relation { id, columns } => {
                    relations.insert(id, self.columns(&columns)?);
                }
                Message::Insert { relation, new } => {
                    let cols = known(&relations, relation)?;
                    txn.extend(self.row(client, cols, &new, at, true).await?);
                }
                Message::Update { relation, old, new } => {
                    let cols = known(&relations, relation)?;
                    if let Some(gone) = old.as_ref().and_then(|o| moved(cols, o, &new)) {
                        txn.push(deletion(gone, at));
                    }
                    txn.extend(self.row(client, cols, &new, at, false).await?);
                }
                Message::Delete { relation, old } => {
                    let cols = known(&relations, relation)?;
                    txn.push(deletion(id_of(cols, &old)?, at));
                }
                Message::Truncate => truncated = true,
                Message::Commit { end_lsn } => {
                    if end_lsn > since {
                        if truncated {
                            return Err(self.truncated());
                        }
                        changes.append(&mut txn);
                        end = Some(end_lsn);
                    }
                    txn.clear();
                    truncated = false;
                }
                Message::Other => {}
            }
        }
        Ok((changes, end))
    }

    fn truncated(&self) -> Error {
        Error::Data(format!(
            "table {} was truncated, which cannot be followed. Delete the state \
             file and each sink's tables to start over",
            self.table.name
        ))
    }

    /// Which place in a row of the stream holds the id and the document.
    fn columns(&self, names: &[String]) -> Result<Columns, Error> {
        let find = |wanted: &str| {
            names
                .iter()
                .position(|n| n == wanted)
                .ok_or_else(|| Error::Data(format!("the stream has no column {wanted}")))
        };
        Ok(Columns {
            id: find(&self.table.id_column)?,
            doc: find(&self.table.doc_column)?,
        })
    }

    /// What a new version of a row means: the document, when it is wanted,
    /// and otherwise the removal of what an older version of it left. A new
    /// row that is not wanted leaves nothing to remove.
    async fn row(
        &self,
        client: &Client,
        cols: &Columns,
        new: &Tuple,
        at: u64,
        inserted: bool,
    ) -> Result<Option<DocChange>, Error> {
        let id = id_of(cols, new)?;
        let text = match new.get(cols.doc) {
            Some(Cell::Text(text)) => Some(text.clone()),
            Some(Cell::Unchanged) => self.fetch(client, &id).await?,
            _ => None,
        };
        let wanted = text
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
            .filter(|doc| doc.is_object() && contain::contains(doc, &self.filter));
        Ok(match (wanted, inserted) {
            (Some(doc), _) => Some(document(id, doc, format!("{at}-pg"))),
            (None, true) => None,
            (None, false) => Some(deletion(id, at)),
        })
    }

    /// The document of a row now, for a change that did not bring it.
    async fn fetch(&self, client: &Client, id: &str) -> Result<Option<String>, Error> {
        let sql = format!(
            "SELECT {doc}::text FROM {table} WHERE {key} = $1::text::{ty}",
            doc = quote_ident(&self.table.doc_column),
            table = self.table.sql_name(),
            key = quote_ident(&self.table.id_column),
            ty = self.id_type,
        );
        let row = client.query_opt(&sql, &[&id]).await.map_err(backend)?;
        Ok(row.and_then(|r| r.get(0)))
    }

    /// Reads the documents after `after`, in id order. `"0"` is the front.
    async fn scan(&self, after: &str) -> Result<Batch, Error> {
        // Through an alias, so that `ORDER BY` means the column and not the
        // text that is selected under the same name.
        let (id, doc) = (
            format!("src.{}", quote_ident(&self.table.id_column)),
            format!("src.{}", quote_ident(&self.table.doc_column)),
        );
        let sql = format!(
            "SELECT {id}::text, {doc}::text FROM {table} AS src
             WHERE ($1::text IS NULL OR {id} > $1::text::{ty}) AND {doc} @> $2::text::jsonb
             ORDER BY {id} LIMIT $3",
            table = self.table.sql_name(),
            ty = self.id_type,
        );
        // "0" is the front. After a row the position is its id in quotes, which
        // is never "0", whatever the ids are.
        let start: Option<String> = match after {
            "0" => None,
            quoted => Some(
                serde_json::from_str(quoted)
                    .map_err(|e| Error::Data(format!("position {quoted:?} is not an id: {e}")))?,
            ),
        };
        let wanted = self.filter.to_string();
        let params: [Param; 3] = [&start, &wanted, &(i64::from(self.limit))];
        let rows = self.client().query(&sql, &params).await.map_err(backend)?;
        let mut changes = vec![];
        for row in &rows {
            let (id, text): (String, String) = (row.get(0), row.get(1));
            let doc: Value = serde_json::from_str(&text)
                .map_err(|e| Error::Data(format!("document {id} is not JSON: {e}")))?;
            changes.push(document(id, doc, "0-read".into()));
        }
        let seq = changes.last().map_or_else(
            || after.to_string(),
            |c| Value::String(c.id.clone()).to_string(),
        );
        self.answered();
        Ok(Batch { seq, changes })
    }

    /// Reads the table from after `since` up to where it ends now, in the
    /// background. The channel closes at the end. Failures are retried forever.
    pub fn spawn_to_end(
        self,
        since: String,
        ahead: usize,
    ) -> (mpsc::Receiver<Batch>, JoinHandle<()>) {
        let (sender, receiver) = mpsc::channel(ahead.max(1));
        let task = tokio::spawn(async move {
            let mut since = since;
            let mut backoff = self.timing.retry_initial;
            loop {
                match self.scan(&since).await {
                    Ok(batch) if batch.changes.is_empty() => return,
                    Ok(batch) => {
                        backoff = self.timing.retry_initial;
                        since = batch.seq.clone();
                        if sender.send(batch).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        self.failed();
                        warn!("reading the table failed, retrying in {backoff:?}: {err}");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(self.timing.retry_max);
                        self.reload().await;
                    }
                }
            }
        });
        (receiver, task)
    }

    /// Follows the table's changes in the background, starting after `since`.
    /// With nothing new it asks again after the idle gap.
    pub fn spawn(self, since: String, ahead: usize) -> (mpsc::Receiver<Batch>, JoinHandle<()>) {
        let (sender, receiver) = mpsc::channel(ahead.max(1));
        let task = tokio::spawn(async move {
            let mut since = since;
            // The last position given out in a batch with changes.
            let mut sent = 0;
            let mut backoff = self.timing.retry_initial;
            while !sender.is_closed() {
                let started = Instant::now();
                match self.changes(&since).await {
                    Ok(batch) => {
                        backoff = self.timing.retry_initial;
                        since = batch.seq.clone();
                        if batch.changes.is_empty() {
                            let position = lsn::parse(&since).unwrap_or(0);
                            self.confirmer.idle(position, sent).await;
                            let spent = started.elapsed();
                            if spent < self.timing.idle_gap {
                                tokio::time::sleep(self.timing.idle_gap - spent).await;
                            }
                        } else {
                            sent = lsn::parse(&batch.seq).unwrap_or(sent);
                            if sender.send(batch).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(err) => {
                        self.failed();
                        warn!("reading changes failed, retrying in {backoff:?}: {err}");
                        tokio::time::sleep(backoff).await;
                        self.reload().await;
                        backoff = (backoff * 2).min(self.timing.retry_max);
                    }
                }
            }
            error!("change reader stopped: nobody is listening");
        });
        (receiver, task)
    }
}

/// Tells the server which positions the engine has stored.
#[derive(Clone)]
pub struct Confirmer {
    client: Shared,
    slot: String,
    /// The highest position the engine has stored.
    stored: Arc<AtomicU64>,
    /// The highest position the server was told about.
    told: Arc<AtomicU64>,
}

impl Confirmer {
    fn new(client: Shared, slot: &str) -> Self {
        Self {
            client,
            slot: slot.to_string(),
            stored: Arc::new(AtomicU64::new(0)),
            told: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Everything up to `seq` is stored. A failure is only logged: the server
    /// keeps more of the log, and the next call catches up.
    pub async fn done(&self, seq: &str) {
        let Some(at) = lsn::parse(seq) else {
            return;
        };
        self.stored.fetch_max(at, Ordering::SeqCst);
        self.tell(at).await;
    }

    /// The reader found nothing new up to `position`, and `sent` is the last
    /// position it gave out. If the engine has stored that, nothing is in
    /// flight, and the log up to `position` can go. Otherwise it waits.
    async fn idle(&self, position: u64, sent: u64) {
        if self.stored.load(Ordering::SeqCst) >= sent {
            self.tell(position).await;
        }
    }

    async fn tell(&self, at: u64) {
        if at <= self.told.load(Ordering::SeqCst) {
            return;
        }
        let client = self.client.lock().unwrap().clone();
        match advance(&client, &self.slot, at).await {
            Ok(()) => {
                self.told.fetch_max(at, Ordering::SeqCst);
            }
            Err(e) => warn!("could not tell the server what was stored, it keeps the log: {e}"),
        }
    }
}

/// Moves the slot forward to `to`, if it is not there already.
async fn advance(client: &Client, slot: &str, to: u64) -> Result<(), Error> {
    let confirmed = client
        .query_opt(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await
        .map_err(backend)?
        .ok_or_else(|| {
            Error::Data(format!(
                "replication slot {slot} does not exist. Delete the state file and each \
                 sink's tables to start over"
            ))
        })?;
    let confirmed: Option<String> = confirmed.get(0);
    let behind = confirmed
        .as_deref()
        .and_then(lsn::parse)
        .is_none_or(|c| to > c);
    if behind {
        client
            .query_one(
                "SELECT pg_replication_slot_advance($1::name, $2::text::pg_lsn)::text",
                &[&slot, &lsn::format(to)],
            )
            .await
            .map_err(backend)?;
    }
    Ok(())
}

/// Where the id and the document are in the rows of the stream.
struct Columns {
    id: usize,
    doc: usize,
}

fn known(relations: &HashMap<u32, Columns>, id: u32) -> Result<&Columns, Error> {
    relations
        .get(&id)
        .ok_or_else(|| Error::Data("a change came before its table was described".into()))
}

fn id_of(cols: &Columns, row: &Tuple) -> Result<String, Error> {
    match row.get(cols.id) {
        Some(Cell::Text(id)) => Ok(id.clone()),
        _ => Err(Error::Data(
            "a change does not say which row it is. The id column has to be the primary key".into(),
        )),
    }
}

/// The old id of a row whose id was changed.
fn moved(cols: &Columns, old: &Tuple, new: &Tuple) -> Option<String> {
    let before = id_of(cols, old).ok()?;
    (id_of(cols, new).ok()? != before).then_some(before)
}

fn document(id: String, mut doc: Value, rev: String) -> DocChange {
    if let Some(object) = doc.as_object_mut() {
        object.insert("_id".into(), Value::String(id.clone()));
    }
    DocChange {
        id,
        rev,
        deleted: false,
        doc,
    }
}

fn deletion(id: String, at: u64) -> DocChange {
    let mut doc = Map::new();
    doc.insert("_id".into(), Value::String(id.clone()));
    doc.insert("_deleted".into(), Value::Bool(true));
    DocChange {
        id,
        rev: format!("{at}-pg"),
        deleted: true,
        doc: Value::Object(doc),
    }
}

/// Checks that the table can be followed, and gives the type of its id.
async fn check(client: &Client, table: &Table) -> Result<String, Error> {
    let level: String = client
        .query_one("SHOW wal_level", &[])
        .await
        .map_err(backend)?
        .get(0);
    if level != "logical" {
        return Err(Error::Data(format!(
            "wal_level is {level}, and following a table needs it to be logical"
        )));
    }
    let name = table.sql_name();
    let id_type = column_type(client, &name, &table.id_column).await?;
    let doc_type = column_type(client, &name, &table.doc_column).await?;
    if doc_type != "jsonb" {
        return Err(Error::Data(format!(
            "column {} is {doc_type}, and has to be jsonb",
            table.doc_column
        )));
    }
    let identity: String = client
        .query_one(
            "SELECT relreplident::text FROM pg_class WHERE oid = $1::text::regclass",
            &[&name],
        )
        .await
        .map_err(backend)?
        .get(0);
    match identity.as_str() {
        "n" => Err(Error::Data(format!(
            "table {name} has REPLICA IDENTITY NOTHING, so its deletions say nothing"
        ))),
        "d" => primary_key_is(client, &name, &table.id_column)
            .await
            .map(|_| id_type),
        _ => Ok(id_type),
    }
}

/// The type of a column of a table, as SQL.
async fn column_type(client: &Client, table: &str, column: &str) -> Result<String, Error> {
    let row = client
        .query_opt(
            "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
             WHERE a.attrelid = $1::text::regclass AND a.attname = $2 AND NOT a.attisdropped",
            &[&table, &column],
        )
        .await
        .map_err(backend)?;
    row.map(|r| r.get::<_, String>(0))
        .ok_or_else(|| Error::Data(format!("table {table} has no column {column}")))
}

/// A deletion carries the primary key and nothing else, so it has to be the id.
async fn primary_key_is(client: &Client, name: &str, id: &str) -> Result<(), Error> {
    let keys = client
        .query(
            "SELECT a.attname::text FROM pg_index i
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
             WHERE i.indrelid = $1::text::regclass AND i.indisprimary",
            &[&name],
        )
        .await
        .map_err(backend)?;
    let keys: Vec<String> = keys.iter().map(|r| r.get(0)).collect();
    match keys.as_slice() {
        [only] if only == id => Ok(()),
        _ => Err(Error::Data(format!(
            "the primary key of {name} has to be the id column {id}, so that deletions carry it \
             (or set REPLICA IDENTITY FULL)"
        ))),
    }
}

#[cfg(test)]
mod live;
#[cfg(test)]
mod tests;
