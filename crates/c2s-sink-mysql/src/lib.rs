//! Writes views into MySQL (8 and later) or MariaDB tables, in the database
//! the address names.
//!
//! Text compares exactly, as it does in the other sinks: tables use a binary
//! collation that does not ignore trailing spaces. A text column that is part
//! of a view's key is a `VARCHAR` of at most 255 characters, fewer for
//! keys of many columns, since an index has a size limit; other text is
//! `LONGTEXT`. Timestamps are `DATETIME(6)`.
//!
//! TLS is asked for in the address, as `?require_ssl=true`. Giving `ca_file`
//! asks for it too, and adds certificates to trust. A lost connection is opened again by the next
//! call, reading the address and credentials again, so a rotated password is
//! picked up.

use std::sync::Mutex;

use async_trait::async_trait;
use c2s_core::{
    plan, Change, Column, ColumnType, Connection, Resolved, Sink, SinkError, Value, ViewSchema,
};
use mysql_async::prelude::*;
use mysql_async::{Conn, Error as MyError, Opts, OptsBuilder, Pool, SslOpts, TxOpts};

const POSITIONS: &str = "_c2s_positions";
/// Serialises table creation, which MySQL does not make safe to run in parallel.
const SETUP_LOCK: &str = "c2s_setup";
/// MySQL's own numbers for a deadlock and for a lock wait that timed out.
const RETRYABLE: [u16; 2] = [1213, 1205];
const ATTEMPTS: usize = 5;
/// A statement takes at most 65535 values. Staying under it, with room to spare.
const MAX_VALUES: usize = 30_000;
/// The most bytes an index can span, with four bytes to a character.
const INDEX_CHARS: usize = 768;
const MAX_KEY_TEXT: usize = 255;

pub struct MySqlSink {
    pool: Mutex<Pool>,
    connection: Connection,
    /// Binary, and no padding with spaces.
    collation: &'static str,
}

fn backend(error: impl std::fmt::Display) -> SinkError {
    SinkError::Backend(error.to_string())
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `message` without the secrets that may have been echoed in it.
fn scrub(message: String, resolved: &Resolved) -> String {
    [
        Some(&resolved.url),
        resolved.user.as_ref(),
        resolved.password.as_ref(),
    ]
    .into_iter()
    .flatten()
    .map(|s| s.expose())
    .filter(|s| !s.is_empty())
    .fold(message, |m, s| m.replace(s, "***"))
}

/// A pool on the address and credentials as they are now.
fn open(connection: &Connection) -> Result<Pool, SinkError> {
    let resolved = connection.endpoint.read().map_err(SinkError::Backend)?;
    let opts = Opts::from_url(resolved.url.expose()).map_err(|e| {
        backend(format!(
            "bad connection string: {}",
            scrub(e.to_string(), &resolved)
        ))
    })?;
    if opts.db_name().is_none() {
        return Err(backend(
            "the address names no database, as in mysql://user@host/database",
        ));
    }
    // Whatever mode the server starts connections in, a value that does not
    // fit fails the batch. Otherwise MySQL cuts text short, and two keys that
    // differ only after the cut become one row. It is a setup command, which
    // is run again each time the pool resets a connection that comes back to it.
    let strict =
        "SET SESSION sql_mode = CONCAT_WS(',', NULLIF(@@sql_mode, ''), 'STRICT_ALL_TABLES')";
    let mut builder = OptsBuilder::from_opts(opts.clone()).setup(vec![strict]);
    if let Some(user) = &resolved.user {
        builder = builder.user(Some(user.expose()));
    }
    if let Some(password) = &resolved.password {
        builder = builder.pass(Some(password.expose()));
    }
    if let Some(ca) = &connection.tls.ca_file {
        connection
            .tls
            .ca()
            .map_err(|e| backend(format!("tls: {e}")))?;
        let own = opts.ssl_opts().cloned().unwrap_or_else(SslOpts::default);
        builder = builder.ssl_opts(own.with_root_certs(vec![std::path::PathBuf::from(ca).into()]));
    }
    Ok(Pool::new(builder))
}

impl MySqlSink {
    /// `connection` says where the address comes from, such as
    /// `mysql://user:pass@host/database`, and optionally the credentials
    /// apart from it, and a certificate authority.
    pub async fn connect(connection: Connection) -> Result<Self, SinkError> {
        let pool = open(&connection)?;
        let mut conn = pool.get_conn().await.map_err(backend)?;
        let version: String = conn
            .query_first("SELECT VERSION()")
            .await
            .map_err(backend)?
            .unwrap_or_default();
        let collation = match version.contains("MariaDB") {
            true => "utf8mb4_nopad_bin",
            false => "utf8mb4_0900_bin",
        };
        drop(conn);
        let sink = Self {
            pool: Mutex::new(pool),
            connection,
            collation,
        };
        let positions = format!(
            "CREATE TABLE IF NOT EXISTS {} (view VARCHAR(255) NOT NULL PRIMARY KEY, \
             batch BIGINT NOT NULL) DEFAULT CHARSET utf8mb4 COLLATE {}",
            quote(POSITIONS),
            sink.collation
        );
        sink.conn()
            .await?
            .query_drop(positions)
            .await
            .map_err(backend)?;
        Ok(sink)
    }

    /// A connection. When none can be had, the address and credentials are
    /// read again, in case they were rotated, and that is tried once.
    async fn conn(&self) -> Result<Conn, SinkError> {
        let pool = self.pool.lock().unwrap().clone();
        let first = pool.get_conn().await;
        let Err(error) = first else {
            return first.map_err(backend);
        };
        log::warn!("mysql connection failed, reading the address again: {error}");
        let fresh = open(&self.connection)?;
        let old = std::mem::replace(&mut *self.pool.lock().unwrap(), fresh.clone());
        // Let go of what the old pool holds, which may still have its old credentials.
        tokio::spawn(async move {
            let _ = old.disconnect().await;
        });
        fresh.get_conn().await.map_err(backend)
    }
}

/// What the server calls the type of a column, for finding out whether
/// a table is the one the view needs.
fn data_type(column: &Column, key: &[String]) -> &'static str {
    match column.ty {
        ColumnType::Text if key.contains(&column.name) => "varchar",
        ColumnType::Text => "longtext",
        ColumnType::Integer => "bigint",
        ColumnType::Real => "double",
        ColumnType::Boolean => "tinyint",
        ColumnType::Timestamp => "datetime",
    }
}

/// The type of a column.
fn sql_type(column: &Column, key: &[String], keys_of_text: usize) -> String {
    match column.ty {
        ColumnType::Text if key.contains(&column.name) => {
            let chars = (INDEX_CHARS / keys_of_text.max(1)).min(MAX_KEY_TEXT);
            format!("VARCHAR({chars})")
        }
        ColumnType::Text => "LONGTEXT".into(),
        ColumnType::Integer => "BIGINT".into(),
        ColumnType::Real => "DOUBLE".into(),
        ColumnType::Boolean => "TINYINT(1)".into(),
        ColumnType::Timestamp => "DATETIME(6)".into(),
    }
}

fn param(value: &Value) -> mysql_async::Value {
    match value {
        Value::Null => mysql_async::Value::NULL,
        Value::Text(s) => mysql_async::Value::Bytes(s.clone().into_bytes()),
        Value::Integer(i) => mysql_async::Value::Int(*i),
        Value::Real(f) => mysql_async::Value::Double(*f),
        Value::Boolean(b) => mysql_async::Value::Int(i64::from(*b)),
    }
}

/// `(?, ?), (?, ?)`, `rows` times.
fn tuples(rows: usize, columns: usize) -> String {
    let one = format!("({})", vec!["?"; columns].join(", "));
    vec![one; rows].join(", ")
}

/// What can go wrong in a batch: a refusal of ours, or an error of the server.
enum Failure {
    Sink(SinkError),
    Server(MyError),
}

impl From<SinkError> for Failure {
    fn from(e: SinkError) -> Self {
        Failure::Sink(e)
    }
}

impl From<MyError> for Failure {
    fn from(e: MyError) -> Self {
        Failure::Server(e)
    }
}

impl Failure {
    /// A deadlock between two transactions, or a lock held too long, is
    /// settled by trying the batch again.
    fn is_retryable(&self) -> bool {
        matches!(self, Failure::Server(MyError::Server(e)) if RETRYABLE.contains(&e.code))
    }

    fn into_sink(self) -> SinkError {
        match self {
            Failure::Sink(e) => e,
            Failure::Server(e) => backend(e),
        }
    }
}

impl MySqlSink {
    /// Makes the view's table, or adds the columns it lacks, and gives the
    /// view a position. Called with the lock for making tables held.
    async fn make(&self, conn: &mut Conn, schema: &ViewSchema) -> Result<(), Failure> {
        let keys_of_text = schema
            .columns
            .iter()
            .filter(|c| c.ty == ColumnType::Text && schema.key.contains(&c.name))
            .count();
        let columns: Vec<String> = schema
            .columns
            .iter()
            .map(|c| {
                format!(
                    "{} {}",
                    quote(&c.name),
                    sql_type(c, &schema.key, keys_of_text)
                )
            })
            .collect();
        let keys: Vec<String> = schema.key.iter().map(|k| quote(k)).collect();
        // A unique key, not a primary key, because key values may be NULL.
        conn.query_drop(format!(
            "CREATE TABLE IF NOT EXISTS {} ({}, UNIQUE KEY {} ({})) DEFAULT CHARSET utf8mb4 COLLATE {}",
            quote(&schema.name),
            columns.join(", "),
            quote(&format!("{}__key", schema.name)),
            keys.join(", "),
            self.collation
        ))
        .await?;

        let existing: Vec<(String, String)> = conn
            .exec(
                "SELECT CAST(column_name AS CHAR), CAST(data_type AS CHAR) FROM information_schema.columns
                 WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position",
                (&schema.name,),
            )
            .await?;
        let existing: Vec<(String, String)> = existing
            .into_iter()
            .map(|(name, ty)| (name, ty.to_lowercase()))
            .collect();
        let expected: Vec<(String, String)> = schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), data_type(c, &schema.key).to_string()))
            .collect();
        // A view can gain columns, always after the ones it had.
        if expected.strip_prefix(existing.as_slice()).is_none() {
            return Err(SinkError::Layout(format!(
                "table {} exists with different columns than the view",
                schema.name
            ))
            .into());
        }
        for column in &schema.columns[existing.len()..] {
            conn.query_drop(format!(
                "ALTER TABLE {} ADD COLUMN {} {}",
                quote(&schema.name),
                quote(&column.name),
                sql_type(column, &schema.key, keys_of_text)
            ))
            .await?;
        }
        self.have_position(conn, &schema.name).await
    }

    /// Makes sure the view has a row in the table of positions. The row is
    /// locked for each batch, and locking a row that is not there locks the
    /// gap it would be in, which makes two views wait for each other.
    async fn have_position(&self, conn: &mut Conn, view: &str) -> Result<(), Failure> {
        conn.exec_drop(
            format!(
                "INSERT IGNORE INTO {} (view, batch) VALUES (?, 0)",
                quote(POSITIONS)
            ),
            (view,),
        )
        .await?;
        Ok(())
    }

    /// One try at applying changes in a transaction. With a batch number, it
    /// is checked against the position first and recorded after. Without
    /// one, the rows are written and the position is left where it is.
    async fn apply_once(
        &self,
        schema: &ViewSchema,
        batch: Option<u64>,
        changes: &[Change],
    ) -> Result<(), Failure> {
        let plan = plan(schema, changes)?;
        let mut conn = self.conn().await?;
        self.have_position(&mut conn, &schema.name).await?;
        // Dropping the transaction on any error below rolls everything back.
        let mut tx = conn.start_transaction(TxOpts::default()).await?;

        // Locking the row also stops a second writer applying the same batch.
        if let Some(batch) = batch {
            let applied: Option<i64> = tx
                .exec_first(
                    format!(
                        "SELECT batch FROM {} WHERE view = ? FOR UPDATE",
                        quote(POSITIONS)
                    ),
                    (&schema.name,),
                )
                .await?;
            if batch <= applied.unwrap_or(0) as u64 {
                return Ok(());
            }
        }

        let table = quote(&schema.name);
        let key_columns: Vec<String> = schema.key.iter().map(|k| quote(k)).collect();

        // A NULL key must match a NULL, which `=` does not do. Keys with no
        // NULL go in one statement per chunk, the rest one by one.
        let (plain, with_nulls): (Vec<_>, Vec<_>) = plan
            .deletes
            .iter()
            .partition(|key| key.iter().all(|v| !matches!(v, Value::Null)));
        let per_statement = (MAX_VALUES / key_columns.len().max(1)).max(1);
        for chunk in plain.chunks(per_statement) {
            let sql = match key_columns.len() {
                1 => format!(
                    "DELETE FROM {table} WHERE {} IN ({})",
                    key_columns[0],
                    vec!["?"; chunk.len()].join(", ")
                ),
                n => format!(
                    "DELETE FROM {table} WHERE ({}) IN ({})",
                    key_columns.join(", "),
                    tuples(chunk.len(), n)
                ),
            };
            let params: Vec<_> = chunk.iter().flat_map(|k| k.iter().map(param)).collect();
            tx.exec_drop(sql, params).await?;
        }
        for key in with_nulls {
            let conditions: Vec<String> = key_columns
                .iter()
                .zip(key)
                .map(|(column, value)| match value {
                    Value::Null => format!("{column} IS NULL"),
                    _ => format!("{column} = ?"),
                })
                .collect();
            let params: Vec<_> = key
                .iter()
                .filter(|v| !matches!(v, Value::Null))
                .map(param)
                .collect();
            tx.exec_drop(
                format!("DELETE FROM {table} WHERE {}", conditions.join(" AND ")),
                params,
            )
            .await?;
        }

        // Deletes finish before the inserts start.
        let names: Vec<String> = schema.columns.iter().map(|c| quote(&c.name)).collect();
        let per_statement = (MAX_VALUES / names.len().max(1)).max(1);
        for chunk in plan.inserts.chunks(per_statement) {
            let sql = format!(
                "INSERT INTO {table} ({}) VALUES {}",
                names.join(", "),
                tuples(chunk.len(), names.len())
            );
            let params: Vec<_> = chunk.iter().flat_map(|row| row.iter().map(param)).collect();
            tx.exec_drop(sql, params).await?;
        }

        if let Some(batch) = batch {
            tx.exec_drop(
                format!("UPDATE {} SET batch = ? WHERE view = ?", quote(POSITIONS)),
                (batch as i64, &schema.name),
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

#[async_trait]
impl Sink for MySqlSink {
    async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
        schema.validate()?;
        let mut conn = self.conn().await?;
        let got: Option<i64> = conn
            .exec_first("SELECT GET_LOCK(?, 60)", (SETUP_LOCK,))
            .await
            .map_err(backend)?;
        if got != Some(1) {
            return Err(backend("could not get the lock for making tables"));
        }
        let made = self.make(&mut conn, schema).await;
        let released: Result<Option<i64>, _> = conn
            .exec_first("SELECT RELEASE_LOCK(?)", (SETUP_LOCK,))
            .await;
        made.map_err(Failure::into_sink)?;
        released.map_err(backend)?;
        Ok(())
    }

    async fn position(&self, view: &str) -> Result<u64, SinkError> {
        let mut conn = self.conn().await?;
        let batch: Option<i64> = conn
            .exec_first(
                format!("SELECT batch FROM {} WHERE view = ?", quote(POSITIONS)),
                (view,),
            )
            .await
            .map_err(backend)?;
        Ok(batch.unwrap_or(0) as u64)
    }

    async fn apply(
        &self,
        schema: &ViewSchema,
        batch: u64,
        changes: &[Change],
    ) -> Result<(), SinkError> {
        self.retrying(schema, Some(batch), changes).await
    }

    async fn apply_part(&self, schema: &ViewSchema, changes: &[Change]) -> Result<(), SinkError> {
        self.retrying(schema, None, changes).await
    }
}

impl MySqlSink {
    /// `apply_once`, again if the server undid the transaction to break a
    /// deadlock.
    async fn retrying(
        &self,
        schema: &ViewSchema,
        batch: Option<u64>,
        changes: &[Change],
    ) -> Result<(), SinkError> {
        schema.validate()?;
        let mut attempt = 1;
        loop {
            match self.apply_once(schema, batch, changes).await {
                Ok(()) => return Ok(()),
                Err(failure) if failure.is_retryable() && attempt < ATTEMPTS => {
                    log::warn!(
                        "mysql write to {} was undone by the server, trying again",
                        schema.name
                    );
                    attempt += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(50 * attempt as u64)).await;
                }
                Err(failure) => return Err(failure.into_sink()),
            }
        }
    }
}

#[cfg(test)]
mod tests;
