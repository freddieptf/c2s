//! Writes views into Postgres tables.
//!
//! Timestamps are `timestamp` (without time zone), matching the contract in
//! `c2s-core`.
//!
//! The connection uses TLS when the server offers it, and then the server's
//! certificate must be trusted: by the system, or by a file of extra
//! certificates. `sslmode=disable` in the URL turns TLS off and
//! `sslmode=require` refuses a server without it. A lost connection is opened
//! again by the next call, reading the address and credentials again, so a
//! rotated password is picked up.

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use c2s_core::{
    plan, quote_ident, Change, ColumnType, Connection, Sink, SinkError, TlsFiles, Value, ViewSchema,
};
use futures::future::try_join_all;
use postgres_native_tls::MakeTlsConnector;
use tokio::sync::{Mutex, MutexGuard};
use tokio_postgres::{types::ToSql, Client};

const POSITIONS: &str = "_c2s_positions";
/// Serialises table creation, which Postgres does not make safe to run in parallel.
const SETUP_LOCK: i64 = 0x6332_7371;

pub struct PostgresSink {
    client: Mutex<Client>,
    schema: String,
    connection: Connection,
}

fn backend(error: tokio_postgres::Error) -> SinkError {
    // The database's own message, not the generic "db error", is the useful part.
    match error.as_db_error() {
        Some(db) => SinkError::Backend(format!("{}: {}", db.code().code(), db.message())),
        None => {
            // The cause, such as an untrusted certificate, is in the sources.
            let mut message = error.to_string();
            let mut cause = std::error::Error::source(&error);
            while let Some(inner) = cause {
                message = format!("{message}: {inner}");
                cause = inner.source();
            }
            SinkError::Backend(message)
        }
    }
}

/// The settings for a connection, read from where the connection says. The
/// user and password may be in the address, or given apart from it, but not
/// both ways.
fn settings(connection: &Connection) -> Result<tokio_postgres::Config, SinkError> {
    let bad = |what: &str| SinkError::Backend(format!("bad connection string: {what}"));
    let resolved = connection.endpoint.read().map_err(SinkError::Backend)?;
    let mut config =
        tokio_postgres::Config::from_str(resolved.url.expose()).map_err(|e| bad(&reason(&e)))?;
    if let Some(user) = &resolved.user {
        if config.get_user().is_some() {
            return Err(bad("the address has a user, and so does the user setting"));
        }
        config.user(user.expose());
    }
    if let Some(password) = &resolved.password {
        if config.get_password().is_some() {
            return Err(bad(
                "the address has a password, and so does the password setting",
            ));
        }
        config.password(password.expose());
    }
    Ok(config)
}

/// What is wrong with a connection string, without repeating it.
fn reason(error: &tokio_postgres::Error) -> String {
    std::error::Error::source(error).map_or_else(|| error.to_string(), |e| e.to_string())
}

fn tls_connector(tls: &TlsFiles) -> Result<MakeTlsConnector, SinkError> {
    let fail = |e: String| SinkError::Backend(format!("tls: {e}"));
    let mut builder = native_tls::TlsConnector::builder();
    if let Some(pem) = tls.ca().map_err(fail)? {
        let certificate = native_tls::Certificate::from_pem(&pem)
            .map_err(|_| fail("`ca_file` is not a PEM certificate".into()))?;
        builder.add_root_certificate(certificate);
    }
    if let Some((cert, key)) = tls.identity().map_err(fail)? {
        let identity = native_tls::Identity::from_pkcs8(&cert, &key)
            .map_err(|_| fail("the client certificate and key are not usable PEM".into()))?;
        builder.identity(identity);
    }
    let connector = builder
        .build()
        .map_err(|e| fail(format!("cannot set up TLS: {e}")))?;
    Ok(MakeTlsConnector::new(connector))
}

/// Runs setup statements that begin and commit a transaction themselves. If
/// one fails the transaction is left open and aborted, and every later
/// statement on the connection would fail with it, so it is rolled back.
async fn run_setup(client: &Client, sql: &str) -> Result<(), SinkError> {
    if let Err(error) = client.batch_execute(sql).await {
        let _ = client.batch_execute("ROLLBACK").await;
        return Err(backend(error));
    }
    Ok(())
}

/// How long to wait for a connection, unless the address says otherwise.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Connects, and keeps the connection going in the background. The address,
/// the credentials and the certificates are read again every time, so that
/// rotated ones are used. Other crates that talk to Postgres use this too.
pub async fn open(connection: &Connection) -> Result<Client, SinkError> {
    let mut config = settings(connection)?;
    // A host that drops packets would otherwise be waited for forever, with
    // the sink's lock held. An address can set its own `connect_timeout`.
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(CONNECT_TIMEOUT);
    }
    let tls = tls_connector(&connection.tls)?;
    let (client, connection) = config.connect(tls).await.map_err(backend)?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            log::error!("postgres connection lost: {error}");
        }
    });
    Ok(client)
}

impl PostgresSink {
    /// `connection` says where the connection string comes from, such as
    /// `postgres://user:pass@host/db`, and optionally the credentials apart
    /// from it, and certificates. Tables go in `schema`, which is created if
    /// needed.
    pub async fn connect(connection: Connection, schema: &str) -> Result<Self, SinkError> {
        let sink = Self {
            client: Mutex::new(open(&connection).await?),
            schema: schema.to_string(),
            connection,
        };
        let setup = format!(
            "BEGIN; SELECT pg_advisory_xact_lock({SETUP_LOCK});
             CREATE SCHEMA IF NOT EXISTS {schema};
             CREATE TABLE IF NOT EXISTS {positions} (view TEXT PRIMARY KEY, batch BIGINT NOT NULL);
             COMMIT;",
            schema = quote_ident(schema),
            positions = sink.positions(),
        );
        run_setup(&*sink.client().await?, &setup).await?;
        Ok(sink)
    }

    /// The connection, opened again first if it was lost.
    async fn client(&self) -> Result<MutexGuard<'_, Client>, SinkError> {
        let mut client = self.client.lock().await;
        if client.is_closed() {
            *client = open(&self.connection).await?;
            log::info!("postgres connection opened again");
        }
        Ok(client)
    }

    fn positions(&self) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(POSITIONS))
    }

    fn table(&self, view: &str) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(view))
    }

    fn sql_type(ty: ColumnType) -> &'static str {
        match ty {
            ColumnType::Text => "text",
            ColumnType::Integer => "bigint",
            ColumnType::Real => "double precision",
            ColumnType::Boolean => "boolean",
            ColumnType::Timestamp => "timestamp without time zone",
        }
    }

    /// `$n` with the cast that tells Postgres what type the parameter has.
    fn placeholder(n: usize, ty: ColumnType) -> String {
        match ty {
            ColumnType::Text => format!("${n}::text"),
            ColumnType::Integer => format!("${n}::bigint"),
            ColumnType::Real => format!("${n}::float8"),
            ColumnType::Boolean => format!("${n}::boolean"),
            ColumnType::Timestamp => format!("CAST(${n}::text AS timestamp)"),
        }
    }

    /// Rows were already converted to their column's type by `c2s_core::plan`.
    fn param(value: &Value) -> Box<dyn ToSql + Sync + Send> {
        match value {
            Value::Null => Box::new(None::<String>),
            Value::Text(s) => Box::new(s.clone()),
            Value::Integer(i) => Box::new(*i),
            Value::Real(f) => Box::new(*f),
            Value::Boolean(b) => Box::new(*b),
        }
    }
}

type Params = Vec<Box<dyn ToSql + Sync + Send>>;

/// Runs one statement for every row of parameters, sending them all before
/// waiting for the answers.
async fn run_all(
    tx: &tokio_postgres::Transaction<'_>,
    statement: &tokio_postgres::Statement,
    rows: Vec<Params>,
) -> Result<(), tokio_postgres::Error> {
    try_join_all(rows.iter().map(|params| async move {
        let refs: Vec<&(dyn ToSql + Sync)> =
            params.iter().map(|p| &**p as &(dyn ToSql + Sync)).collect();
        tx.execute(statement, &refs).await
    }))
    .await?;
    Ok(())
}

/// A NULL has no type of its own; Postgres wants the type its column has.
fn params_for(types: &[ColumnType], values: &[Value]) -> Params {
    types
        .iter()
        .zip(values)
        .map(|(ty, value)| match (value, ty) {
            (Value::Null, ColumnType::Integer) => Box::new(None::<i64>) as _,
            (Value::Null, ColumnType::Real) => Box::new(None::<f64>) as _,
            (Value::Null, ColumnType::Boolean) => Box::new(None::<bool>) as _,
            _ => PostgresSink::param(value),
        })
        .collect()
}

#[async_trait]
impl Sink for PostgresSink {
    async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
        schema.validate()?;
        let columns: Vec<String> = schema
            .columns
            .iter()
            .map(|c| format!("{} {}", quote_ident(&c.name), Self::sql_type(c.ty)))
            .collect();
        let keys: Vec<String> = schema.key.iter().map(|k| quote_ident(k)).collect();
        let table = self.table(&schema.name);
        // A unique index, not a primary key, because key values may be NULL.
        let create = format!(
            "BEGIN; SELECT pg_advisory_xact_lock({SETUP_LOCK});
             CREATE TABLE IF NOT EXISTS {table} ({});
             CREATE UNIQUE INDEX IF NOT EXISTS {} ON {table} ({});
             COMMIT;",
            columns.join(", "),
            quote_ident(&format!("{}__key", schema.name)),
            keys.join(", "),
        );
        let client = self.client().await?;
        run_setup(&client, &create).await?;

        let rows = client
            .query(
                "SELECT column_name::text, data_type::text FROM information_schema.columns
                 WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
                &[&self.schema, &schema.name],
            )
            .await
            .map_err(backend)?;
        let existing: Vec<(String, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        let expected: Vec<(String, String)> = schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), Self::sql_type(c.ty).to_string()))
            .collect();
        // A view can gain columns, always after the ones it had.
        let Some(added) = expected.strip_prefix(existing.as_slice()) else {
            return Err(SinkError::Layout(format!(
                "table {} exists with different columns than the view",
                schema.name
            )));
        };
        for (name, ty) in added {
            client
                .batch_execute(&format!(
                    "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {} {ty}",
                    quote_ident(name)
                ))
                .await
                .map_err(backend)?;
        }
        Ok(())
    }

    async fn position(&self, view: &str) -> Result<u64, SinkError> {
        let client = self.client().await?;
        let row = client
            .query_opt(
                &format!("SELECT batch FROM {} WHERE view = $1", self.positions()),
                &[&view],
            )
            .await
            .map_err(backend)?;
        Ok(row.map_or(0, |r| r.get::<_, i64>(0) as u64))
    }

    async fn apply(
        &self,
        schema: &ViewSchema,
        batch: u64,
        changes: &[Change],
    ) -> Result<(), SinkError> {
        self.write(schema, Some(batch), changes).await
    }

    async fn apply_part(&self, schema: &ViewSchema, changes: &[Change]) -> Result<(), SinkError> {
        self.write(schema, None, changes).await
    }
}

impl PostgresSink {
    /// Applies changes in one transaction. With a batch number, it is checked
    /// against the position first and recorded after. Without one, the rows
    /// are written and the position is left where it is.
    async fn write(
        &self,
        schema: &ViewSchema,
        batch: Option<u64>,
        changes: &[Change],
    ) -> Result<(), SinkError> {
        schema.validate()?;
        let plan = plan(schema, changes)?;
        let mut client = self.client().await?;
        // Dropping the transaction on any error below rolls everything back.
        let tx = client.transaction().await.map_err(backend)?;

        // Locking the row also stops a second writer applying the same batch.
        if let Some(batch) = batch {
            let applied = tx
                .query_opt(
                    &format!(
                        "SELECT batch FROM {} WHERE view = $1 FOR UPDATE",
                        self.positions()
                    ),
                    &[&schema.name],
                )
                .await
                .map_err(backend)?
                .map_or(0, |r| r.get::<_, i64>(0) as u64);
            if batch <= applied {
                return Ok(());
            }
        }

        let table = self.table(&schema.name);
        let types: Vec<ColumnType> = schema.columns.iter().map(|c| c.ty).collect();
        let key_types: Vec<ColumnType> = schema
            .key
            .iter()
            .map(|k| types[schema.columns.iter().position(|c| &c.name == k).unwrap()])
            .collect();

        let names: Vec<String> = schema
            .columns
            .iter()
            .map(|c| quote_ident(&c.name))
            .collect();
        let values: Vec<String> = types
            .iter()
            .enumerate()
            .map(|(i, ty)| Self::placeholder(i + 1, *ty))
            .collect();
        let insert = tx
            .prepare(&format!(
                "INSERT INTO {table} ({}) VALUES ({})",
                names.join(", "),
                values.join(", ")
            ))
            .await
            .map_err(backend)?;

        // A NULL key must match a NULL, which `=` does not do, and
        // `IS NOT DISTINCT FROM` would scan the whole table instead of using
        // the index on the key. So each delete says `IS NULL` for its NULL
        // columns and `=` for the rest, and keys of the same shape share a
        // statement.
        let mut shapes: Vec<(Vec<bool>, Vec<Params>)> = Vec::new();
        for key in &plan.deletes {
            let nulls: Vec<bool> = key.iter().map(|v| matches!(v, Value::Null)).collect();
            let known_types: Vec<ColumnType> = key_types
                .iter()
                .zip(&nulls)
                .filter(|(_, null)| !**null)
                .map(|(ty, _)| *ty)
                .collect();
            let known: Vec<Value> = key
                .iter()
                .zip(&nulls)
                .filter(|(_, null)| !**null)
                .map(|(v, _)| v.clone())
                .collect();
            let params = params_for(&known_types, &known);
            match shapes.iter_mut().find(|(shape, _)| *shape == nulls) {
                Some((_, rows)) => rows.push(params),
                None => shapes.push((nulls, vec![params])),
            }
        }
        for (nulls, rows) in shapes {
            let mut n = 0;
            let conditions: Vec<String> = schema
                .key
                .iter()
                .zip(&key_types)
                .zip(&nulls)
                .map(|((k, ty), null)| {
                    if *null {
                        format!("{} IS NULL", quote_ident(k))
                    } else {
                        n += 1;
                        format!("{} = {}", quote_ident(k), Self::placeholder(n, *ty))
                    }
                })
                .collect();
            let delete = tx
                .prepare(&format!(
                    "DELETE FROM {table} WHERE {}",
                    conditions.join(" AND ")
                ))
                .await
                .map_err(backend)?;
            run_all(&tx, &delete, rows).await.map_err(backend)?;
        }
        // Deletes finish before the inserts start. The statements of a group
        // are sent together without waiting for each answer.
        let inserts = plan
            .inserts
            .iter()
            .map(|row| params_for(&types, row))
            .collect();
        run_all(&tx, &insert, inserts).await.map_err(backend)?;

        if let Some(batch) = batch {
            tx.execute(
                &format!(
                    "INSERT INTO {} (view, batch) VALUES ($1, $2)
                     ON CONFLICT (view) DO UPDATE SET batch = EXCLUDED.batch",
                    self.positions()
                ),
                &[&schema.name, &(batch as i64)],
            )
            .await
            .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use c2s_core::contract::Inspect;

    /// Set `PG_TEST_URL` (for example `postgres://postgres:test@127.0.0.1:55432/postgres`)
    /// to run these. They are skipped without it.
    fn from_env() -> Connection {
        Connection {
            endpoint: c2s_core::Endpoint {
                url: c2s_core::SecretRef::Env("PG_TEST_URL".into()),
                user: None,
                password: None,
            },
            tls: TlsFiles::default(),
        }
    }

    async fn sink() -> Option<PostgresSink> {
        std::env::var("PG_TEST_URL").ok()?;
        Some(PostgresSink::connect(from_env(), "c2s_test").await.unwrap())
    }

    #[async_trait]
    impl Inspect for PostgresSink {
        async fn rows(&self, schema: &ViewSchema) -> Vec<Vec<Value>> {
            let select: Vec<String> = schema
                .columns
                .iter()
                .map(|c| match c.ty {
                    ColumnType::Timestamp => format!("{}::text", quote_ident(&c.name)),
                    _ => quote_ident(&c.name),
                })
                .collect();
            let client = self.client.lock().await;
            let rows = client
                .query(
                    &format!(
                        "SELECT {} FROM {}",
                        select.join(", "),
                        self.table(&schema.name)
                    ),
                    &[],
                )
                .await
                .unwrap();
            rows.iter()
                .map(|row| {
                    schema
                        .columns
                        .iter()
                        .enumerate()
                        .map(|(i, c)| match c.ty {
                            ColumnType::Text | ColumnType::Timestamp => row
                                .get::<_, Option<String>>(i)
                                .map_or(Value::Null, Value::Text),
                            ColumnType::Integer => row
                                .get::<_, Option<i64>>(i)
                                .map_or(Value::Null, Value::Integer),
                            ColumnType::Real => row
                                .get::<_, Option<f64>>(i)
                                .map_or(Value::Null, Value::Real),
                            ColumnType::Boolean => row
                                .get::<_, Option<bool>>(i)
                                .map_or(Value::Null, Value::Boolean),
                        })
                        .collect()
                })
                .collect()
        }
    }

    c2s_core::sink_contract_tests!(sink);

    /// A connection that the server closed is opened again by the next call.
    #[tokio::test]
    async fn a_lost_connection_is_opened_again() {
        let (Some(sink), Some(other)) = (sink().await, sink().await) else {
            return;
        };
        let view = format!("lost_{}", std::process::id());
        let schema = ViewSchema {
            name: view.clone(),
            columns: vec![c2s_core::Column {
                name: "id".into(),
                ty: ColumnType::Text,
            }],
            key: vec!["id".into()],
        };
        sink.prepare(&schema).await.unwrap();
        let pid: i32 = sink
            .client
            .lock()
            .await
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        other
            .client
            .lock()
            .await
            .execute("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        while !sink.client.lock().await.is_closed() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        let batch = sink.position(&view).await.unwrap() + 1;
        let row = [Change::Insert(vec![Value::Text("a".into())])];
        sink.apply(&schema, batch, &row).await.unwrap();
        assert_eq!(sink.position(&view).await.unwrap(), batch);
    }

    /// A file that only its owner can read, removed with the value.
    struct Private(std::path::PathBuf);

    impl Private {
        fn new(name: &str, text: &str) -> Self {
            use std::os::unix::fs::PermissionsExt;
            let path = std::env::temp_dir().join(format!("c2s-pg-{}-{name}", std::process::id()));
            std::fs::write(&path, text).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            Private(path)
        }

        fn set(&self, text: &str) {
            std::fs::write(&self.0, text).unwrap();
        }

        fn secret(&self) -> c2s_core::SecretRef {
            c2s_core::SecretRef::File(self.0.to_string_lossy().into_owned())
        }
    }

    impl Drop for Private {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    /// The test server's address without its user and password, and those two.
    fn apart() -> Option<(String, String, String)> {
        let config = tokio_postgres::Config::from_str(&std::env::var("PG_TEST_URL").ok()?).unwrap();
        let host = match &config.get_hosts()[0] {
            tokio_postgres::config::Host::Tcp(host) => host.clone(),
            other => panic!("{other:?}"),
        };
        let url = format!(
            "postgres://{host}:{}/{}",
            config.get_ports()[0],
            config.get_dbname().unwrap()
        );
        let password = String::from_utf8(config.get_password().unwrap().to_vec()).unwrap();
        Some((url, config.get_user().unwrap().to_string(), password))
    }

    fn view_of(name: &str) -> ViewSchema {
        ViewSchema {
            name: format!("{name}_{}", std::process::id()),
            columns: vec![c2s_core::Column {
                name: "id".into(),
                ty: ColumnType::Text,
            }],
            key: vec!["id".into()],
        }
    }

    fn files(url: &Private, user: Option<&Private>, password: Option<&Private>) -> Connection {
        Connection {
            endpoint: c2s_core::Endpoint {
                url: url.secret(),
                user: user.map(Private::secret),
                password: password.map(Private::secret),
            },
            tls: TlsFiles::default(),
        }
    }

    #[tokio::test]
    async fn credentials_can_be_kept_apart_from_the_address() {
        let Some((address, user, password)) = apart() else {
            return;
        };
        let url = Private::new("apart-url", &address);
        let user = Private::new("apart-user", &format!("{user}\n"));
        let password = Private::new("apart-password", &format!("{password}\n"));
        let sink = PostgresSink::connect(files(&url, Some(&user), Some(&password)), "c2s_test")
            .await
            .unwrap();
        let schema = view_of("apart");
        sink.prepare(&schema).await.unwrap();
        assert_eq!(sink.position(&schema.name).await.unwrap(), 0);
    }

    /// The password is read again when the connection is opened again, so a
    /// rotated one is used, and one the server refuses is not shown.
    #[tokio::test]
    async fn a_rotated_password_is_used_when_the_connection_is_opened_again() {
        let Some((address, user, password)) = apart() else {
            return;
        };
        let url = Private::new("rotate-url", &address);
        let user = Private::new("rotate-user", &user);
        let secret = Private::new("rotate-password", &password);
        let sink = PostgresSink::connect(files(&url, Some(&user), Some(&secret)), "c2s_test")
            .await
            .unwrap();
        let schema = view_of("rotate");
        sink.prepare(&schema).await.unwrap();
        let row = [Change::Insert(vec![Value::Text("a".into())])];

        // Lose the connection, then offer a wrong password.
        let pid: i32 = sink
            .client
            .lock()
            .await
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        let Some(other) = sink_other().await else {
            return;
        };
        other
            .client
            .lock()
            .await
            .execute("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        while !sink.client.lock().await.is_closed() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        secret.set("canary-wrong-password-4c1e");
        let error = sink.apply(&schema, 1, &row).await.unwrap_err().to_string();
        assert!(error.contains("password authentication failed"), "{error}");
        assert!(!error.contains("canary"), "{error}");

        // The right one again, and the next call gets through.
        secret.set(&password);
        sink.apply(&schema, 1, &row).await.unwrap();
        assert_eq!(sink.position(&schema.name).await.unwrap(), 1);
    }

    async fn sink_other() -> Option<PostgresSink> {
        sink().await
    }

    /// A setup that fails halfway must not leave the connection in a
    /// transaction that is aborted, or nothing works until a restart.
    #[tokio::test]
    async fn a_failed_prepare_leaves_the_connection_usable() {
        let Some(sink) = sink().await else { return };
        let view = view_of("setup_fails");
        let table = sink.table(&view.name);
        // Duplicates make the unique index fail, after the table was found.
        let client = sink.client().await.unwrap();
        client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id text);
                 INSERT INTO {table} VALUES ('a'), ('a')"
            ))
            .await
            .unwrap();
        drop(client);
        assert!(sink.prepare(&view).await.is_err());
        assert_eq!(sink.position(&view.name).await.unwrap(), 0);
        let client = sink.client().await.unwrap();
        client
            .batch_execute(&format!("DROP TABLE {table}"))
            .await
            .unwrap();
    }

    /// Nothing about a password reaches an error, whatever goes wrong.
    #[tokio::test]
    async fn a_password_is_not_shown_by_any_failure() {
        const CANARY: &str = "canary-9f3a7c1e";
        async fn attempt(url: String, password: Option<&Private>) -> Option<String> {
            let url = Private::new("canary-url", &url);
            let connection = files(&url, None, password);
            let failed = PostgresSink::connect(connection, "c2s_test").await.err();
            failed.map(|e| format!("{e} {e:?}"))
        }
        let password = Private::new("canary-password", CANARY);
        let cases = [
            // Nobody there.
            format!("postgres://me:{CANARY}@127.0.0.1:1/db"),
            format!("postgres://me:{CANARY}@127.0.0.1:1/db?sslmode=require"),
            // Not a connection string.
            format!("postgres://me:{CANARY}@host:notaport/db"),
            format!("postgres://me:{CANARY}@127.0.0.1/db?sslmode=bogus{CANARY}"),
            // Passwords with characters that should have been escaped.
            format!("postgres://me:{CANARY}/x@127.0.0.1:1/db"),
            format!("postgres://me:{CANARY}@@127.0.0.1:1/db"),
            format!("postgres://me:{CANARY}#frag@127.0.0.1:1/db"),
            format!("postgres://me:{CANARY} x@127.0.0.1:1/db"),
            format!("postgres://me:{CANARY}%zz@127.0.0.1:1/db"),
            format!("host=127.0.0.1 port=1 user=me password='{CANARY}"),
            format!("host=127.0.0.1 port=1 user=me password={CANARY} port=x"),
            format!("not a url {CANARY}"),
            format!("host=127.0.0.1 port=1 user=me password={CANARY} sslmode=bogus"),
        ];
        for url in cases {
            let error = attempt(url.clone(), None).await.expect("fails");
            assert!(!error.contains(CANARY), "{url}: {error}");
        }
        // A password in two places.
        let both = format!("postgres://me:{CANARY}@127.0.0.1:1/db");
        let error = attempt(both, Some(&password)).await.expect("fails");
        assert!(!error.contains(CANARY), "{error}");
        assert!(error.contains("so does the password setting"), "{error}");
    }

    /// Certificates that cannot be used are named, without what is in them.
    #[tokio::test]
    async fn certificates_that_cannot_be_used_are_named_without_their_content() {
        let url = Private::new("tls-url", "postgres://me@127.0.0.1:1/db");
        let junk = Private::new("tls-junk", "not a certificate, canary-content");
        let path = junk.0.to_string_lossy().into_owned();
        let attempt = |tls: TlsFiles| {
            let mut connection = files(&url, None, None);
            connection.tls = tls;
            async move {
                PostgresSink::connect(connection, "c2s_test")
                    .await
                    .err()
                    .unwrap()
                    .to_string()
            }
        };
        let ca = TlsFiles {
            ca_file: Some(path.clone()),
            ..Default::default()
        };
        let error = attempt(ca).await;
        assert!(error.contains("not a PEM certificate"), "{error}");
        let client = TlsFiles {
            client_cert_file: Some(path.clone()),
            client_key_file: Some(path),
            ..Default::default()
        };
        let error = attempt(client).await;
        assert!(error.contains("not usable PEM"), "{error}");
        let missing = TlsFiles {
            ca_file: Some("/no/such/ca.pem".into()),
            ..Default::default()
        };
        let error = attempt(missing).await;
        assert!(error.contains("cannot read /no/such/ca.pem"), "{error}");
        assert!(!error.contains("canary-content"));
    }

    /// A restarted process finds the position Postgres kept.
    #[tokio::test]
    async fn position_survives_reconnecting() {
        let Some(first) = sink().await else { return };
        let view = format!("reconnect_{}", std::process::id());
        let schema = ViewSchema {
            name: view.clone(),
            columns: vec![c2s_core::Column {
                name: "id".into(),
                ty: ColumnType::Text,
            }],
            key: vec!["id".into()],
        };
        first.prepare(&schema).await.unwrap();
        let batch = first.position(&view).await.unwrap() + 1;
        first
            .apply(
                &schema,
                batch,
                &[Change::Insert(vec![Value::Text("a".into())])],
            )
            .await
            .unwrap();
        drop(first);
        let second = sink().await.unwrap();
        assert_eq!(second.position(&view).await.unwrap(), batch);
    }
}
