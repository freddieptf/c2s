//! Writes views into a DuckDB file.
//!
//! DuckDB lets one process at a time hold a file open for writing, so the file
//! is opened for each operation and closed again. Others can query it between
//! batches, and while they do, delivery fails and is retried.
//!
//! Tables have no index on the key. Each batch is loaded into temporary tables
//! and applied with one delete and one insert.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use c2s_core::{plan, quote_ident, Change, ColumnType, Plan, Sink, SinkError, Value, ViewSchema};
use duckdb::{appender_params_from_iter, params, Connection, OptionalExt};
use tokio::sync::Mutex;

const POSITIONS: &str = "_c2s_positions";

pub struct DuckDbSink {
    path: PathBuf,
    /// The file is opened by one operation at a time.
    open: Arc<Mutex<()>>,
}

fn backend(error: duckdb::Error) -> SinkError {
    SinkError::Backend(error.to_string())
}

fn sql_type(ty: ColumnType) -> &'static str {
    match ty {
        ColumnType::Text => "VARCHAR",
        ColumnType::Integer => "BIGINT",
        ColumnType::Real => "DOUBLE",
        ColumnType::Boolean => "BOOLEAN",
        ColumnType::Timestamp => "TIMESTAMP",
    }
}

fn param(value: &Value) -> duckdb::types::Value {
    use duckdb::types::Value as Duck;
    match value {
        Value::Null => Duck::Null,
        Value::Boolean(b) => Duck::Boolean(*b),
        Value::Integer(i) => Duck::BigInt(*i),
        Value::Real(f) => Duck::Double(*f),
        Value::Text(s) => Duck::Text(s.clone()),
    }
}

impl DuckDbSink {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, SinkError> {
        let sink = Self {
            path: path.as_ref().to_path_buf(),
            open: Arc::default(),
        };
        sink.with_file(|conn| {
            conn.execute_batch(&format!(
                "CREATE TABLE IF NOT EXISTS {POSITIONS} \
                 (view VARCHAR PRIMARY KEY, batch BIGINT NOT NULL)"
            ))
            .map_err(backend)
        })
        .await?;
        Ok(sink)
    }

    /// Opens the file, runs `work` on a thread that may block, and closes it.
    /// A transaction that `work` leaves open is rolled back by closing.
    async fn with_file<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Connection) -> Result<T, SinkError> + Send + 'static,
    ) -> Result<T, SinkError> {
        let one_at_a_time = self.open.clone().lock_owned().await;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            // Held here, so that it lasts as long as the file is open even if
            // the caller stops waiting.
            let _one_at_a_time = one_at_a_time;
            work(&Connection::open(path).map_err(backend)?)
        })
        .await
        .map_err(|e| SinkError::Backend(e.to_string()))?
    }
}

fn columns_of(conn: &Connection, table: &str) -> duckdb::Result<Vec<(String, String)>> {
    let mut statement = conn.prepare(
        "SELECT column_name, data_type FROM information_schema.columns
         WHERE table_schema = current_schema() AND table_name = ?
         ORDER BY ordinal_position",
    )?;
    let rows = statement.query_map(params![table], |row| Ok((row.get(0)?, row.get(1)?)))?;
    rows.collect()
}

fn create_table(conn: &Connection, schema: &ViewSchema) -> Result<(), SinkError> {
    let table = quote_ident(&schema.name);
    let expected: Vec<(String, String)> = schema
        .columns
        .iter()
        .map(|c| (c.name.clone(), sql_type(c.ty).to_string()))
        .collect();
    let columns: Vec<String> = expected
        .iter()
        .map(|(name, ty)| format!("{} {ty}", quote_ident(name)))
        .collect();
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {table} ({})",
        columns.join(", ")
    ))
    .map_err(backend)?;

    let existing = columns_of(conn, &schema.name).map_err(backend)?;
    // A view can gain columns, always after the ones it had.
    let Some(added) = expected.strip_prefix(existing.as_slice()) else {
        return Err(SinkError::Layout(format!(
            "table {} exists with different columns than the view",
            schema.name
        )));
    };
    for (name, ty) in added {
        conn.execute_batch(&format!(
            "ALTER TABLE {table} ADD COLUMN {} {ty}",
            quote_ident(name)
        ))
        .map_err(backend)?;
    }
    Ok(())
}

fn position_of(conn: &Connection, view: &str) -> Result<u64, SinkError> {
    let batch: Option<i64> = conn
        .query_row(
            &format!("SELECT batch FROM {POSITIONS} WHERE view = ?"),
            params![view],
            |row| row.get(0),
        )
        .optional()
        .map_err(backend)?;
    Ok(batch.unwrap_or(0) as u64)
}

/// Creates a temporary table of some columns of a view and fills it with rows.
/// Timestamps are loaded as text and converted when they are used.
fn stage(
    conn: &Connection,
    name: &str,
    columns: &[(&str, ColumnType)],
    rows: &[Vec<Value>],
) -> duckdb::Result<()> {
    let declared: Vec<String> = columns
        .iter()
        .map(|(column, ty)| {
            let ty = match ty {
                ColumnType::Timestamp => "VARCHAR",
                other => sql_type(*other),
            };
            format!("{} {ty}", quote_ident(column))
        })
        .collect();
    conn.execute_batch(&format!(
        "CREATE TEMP TABLE {name} ({})",
        declared.join(", ")
    ))?;
    let mut appender = conn.appender(name)?;
    for row in rows {
        appender.append_row(appender_params_from_iter(row.iter().map(param)))?;
    }
    appender.flush()
}

/// The columns of a staged table, converted to the types of the view's table.
fn typed(columns: &[(&str, ColumnType)]) -> Vec<String> {
    columns
        .iter()
        .map(|(column, ty)| {
            format!(
                "CAST({0} AS {1}) AS {0}",
                quote_ident(column),
                sql_type(*ty)
            )
        })
        .collect()
}

fn write(
    conn: &Connection,
    schema: &ViewSchema,
    batch: Option<u64>,
    plan: &Plan,
) -> duckdb::Result<()> {
    let table = quote_ident(&schema.name);
    let columns: Vec<(&str, ColumnType)> = schema
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.ty))
        .collect();
    let keys: Vec<(&str, ColumnType)> = schema
        .key
        .iter()
        .filter_map(|k| columns.iter().find(|(name, _)| name == k).copied())
        .collect();
    let names: Vec<String> = columns.iter().map(|(c, _)| quote_ident(c)).collect();

    conn.execute_batch("BEGIN")?;
    if !plan.deletes.is_empty() {
        stage(conn, "_c2s_delete", &keys, &plan.deletes)?;
        // A NULL key must match a NULL, which `=` does not do.
        let matches: Vec<String> = keys
            .iter()
            .map(|(k, _)| format!("t.{0} IS NOT DISTINCT FROM d.{0}", quote_ident(k)))
            .collect();
        conn.execute_batch(&format!(
            "DELETE FROM {table} AS t USING (SELECT {} FROM _c2s_delete) AS d WHERE {};
             DROP TABLE _c2s_delete;",
            typed(&keys).join(", "),
            matches.join(" AND ")
        ))?;
    }
    if !plan.inserts.is_empty() {
        stage(conn, "_c2s_insert", &columns, &plan.inserts)?;
        conn.execute_batch(&format!(
            "INSERT INTO {table} ({}) SELECT {} FROM _c2s_insert;
             DROP TABLE _c2s_insert;",
            names.join(", "),
            typed(&columns).join(", ")
        ))?;
    }
    if let Some(batch) = batch {
        conn.execute(
            &format!(
                "INSERT INTO {POSITIONS} (view, batch) VALUES (?, ?) \
                 ON CONFLICT (view) DO UPDATE SET batch = excluded.batch"
            ),
            params![schema.name, batch as i64],
        )?;
    }
    conn.execute_batch("COMMIT")
}

#[async_trait]
impl Sink for DuckDbSink {
    async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
        schema.validate()?;
        let schema = schema.clone();
        self.with_file(move |conn| create_table(conn, &schema))
            .await
    }

    async fn position(&self, view: &str) -> Result<u64, SinkError> {
        let view = view.to_string();
        self.with_file(move |conn| position_of(conn, &view)).await
    }

    async fn apply(
        &self,
        schema: &ViewSchema,
        batch: u64,
        changes: &[Change],
    ) -> Result<(), SinkError> {
        schema.validate()?;
        let plan = plan(schema, changes)?;
        let schema = schema.clone();
        self.with_file(move |conn| {
            if batch <= position_of(conn, &schema.name)? {
                return Ok(());
            }
            write(conn, &schema, Some(batch), &plan).map_err(backend)
        })
        .await
    }

    async fn apply_part(&self, schema: &ViewSchema, changes: &[Change]) -> Result<(), SinkError> {
        schema.validate()?;
        let plan = plan(schema, changes)?;
        let schema = schema.clone();
        self.with_file(move |conn| write(conn, &schema, None, &plan).map_err(backend))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use c2s_core::contract::Inspect;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// A sink on a file of its own, removed with it.
    struct Temp {
        sink: DuckDbSink,
        dir: PathBuf,
    }

    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    async fn temp() -> Temp {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "c2s-duckdb-sink-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let sink = DuckDbSink::open(dir.join("out.duckdb")).await.unwrap();
        Temp { sink, dir }
    }

    #[async_trait]
    impl Sink for Temp {
        async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
            self.sink.prepare(schema).await
        }
        async fn position(&self, view: &str) -> Result<u64, SinkError> {
            self.sink.position(view).await
        }
        async fn apply(
            &self,
            schema: &ViewSchema,
            batch: u64,
            changes: &[Change],
        ) -> Result<(), SinkError> {
            self.sink.apply(schema, batch, changes).await
        }
        async fn apply_part(
            &self,
            schema: &ViewSchema,
            changes: &[Change],
        ) -> Result<(), SinkError> {
            self.sink.apply_part(schema, changes).await
        }
    }

    fn rows(conn: &Connection, schema: &ViewSchema) -> duckdb::Result<Vec<Vec<Value>>> {
        let select: Vec<String> = schema
            .columns
            .iter()
            .map(|c| match c.ty {
                ColumnType::Timestamp => format!("CAST({} AS VARCHAR)", quote_ident(&c.name)),
                _ => quote_ident(&c.name),
            })
            .collect();
        let mut statement = conn.prepare(&format!(
            "SELECT {} FROM {}",
            select.join(", "),
            quote_ident(&schema.name)
        ))?;
        let rows = statement.query_map([], |row| {
            schema
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    Ok(match c.ty {
                        ColumnType::Text | ColumnType::Timestamp => {
                            row.get::<_, Option<String>>(i)?.map(Value::Text)
                        }
                        ColumnType::Integer => row.get::<_, Option<i64>>(i)?.map(Value::Integer),
                        ColumnType::Real => row.get::<_, Option<f64>>(i)?.map(Value::Real),
                        ColumnType::Boolean => row.get::<_, Option<bool>>(i)?.map(Value::Boolean),
                    }
                    .unwrap_or(Value::Null))
                })
                .collect()
        })?;
        rows.collect()
    }

    #[async_trait]
    impl Inspect for Temp {
        async fn rows(&self, schema: &ViewSchema) -> Vec<Vec<Value>> {
            let schema = schema.clone();
            self.sink
                .with_file(move |conn| rows(conn, &schema).map_err(backend))
                .await
                .unwrap()
        }
    }

    c2s_core::sink_contract_tests!(|| async { Some(temp().await) });

    fn one_column() -> ViewSchema {
        ViewSchema {
            name: "v".into(),
            columns: vec![c2s_core::Column {
                name: "id".into(),
                ty: ColumnType::Text,
            }],
            key: vec!["id".into()],
        }
    }

    /// The file is closed between operations, so that it can be opened by
    /// others, and the position in it is what a new sink carries on from.
    #[tokio::test]
    async fn the_file_is_free_between_batches() {
        let temp = temp().await;
        let schema = one_column();
        temp.prepare(&schema).await.unwrap();
        temp.apply(&schema, 3, &[Change::Insert(vec![Value::Text("a".into())])])
            .await
            .unwrap();

        let path = temp.dir.join("out.duckdb");
        let lock = std::process::Command::new("fuser").arg(&path).output();
        if let Ok(lock) = lock {
            assert!(lock.stdout.is_empty(), "the file is still open");
        }
        let again = DuckDbSink::open(&path).await.unwrap();
        again.prepare(&schema).await.unwrap();
        assert_eq!(again.position("v").await.unwrap(), 3);
    }
}
