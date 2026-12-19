//! Writes views into a SQLite file.

use std::path::Path;

use async_trait::async_trait;
use c2s_core::{plan, quote_ident, Change, ColumnType, Sink, SinkError, Value, ViewSchema};
use libsql::{params, params_from_iter, Builder, Connection};
use tokio::sync::Mutex;

const POSITIONS: &str = "_c2s_positions";

pub struct SqliteSink {
    conn: Connection,
    /// Transactions share the connection, so batches are applied one at a time.
    applying: Mutex<()>,
}

fn backend(error: libsql::Error) -> SinkError {
    SinkError::Backend(error.to_string())
}

impl SqliteSink {
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, SinkError> {
        let conn = Builder::new_local(path)
            .build()
            .await
            .map_err(backend)?
            .connect()
            .map_err(backend)?;
        // Readers of the file should not block us, nor we them.
        conn.query("PRAGMA journal_mode = WAL", ())
            .await
            .map_err(backend)?;
        conn.query("PRAGMA busy_timeout = 5000", ())
            .await
            .map_err(backend)?;
        conn.execute(
            &format!(
                "CREATE TABLE IF NOT EXISTS {POSITIONS} \
                 (view TEXT PRIMARY KEY, batch INTEGER NOT NULL)"
            ),
            (),
        )
        .await
        .map_err(backend)?;
        Ok(Self {
            conn,
            applying: Mutex::new(()),
        })
    }

    fn declared_type(ty: ColumnType) -> &'static str {
        match ty {
            ColumnType::Text => "TEXT",
            ColumnType::Integer => "INTEGER",
            ColumnType::Real => "REAL",
            ColumnType::Boolean => "BOOLEAN",
            // Stored as text, which sorts and compares correctly in this form.
            ColumnType::Timestamp => "TEXT",
        }
    }

    fn param(value: &Value) -> libsql::Value {
        match value {
            Value::Null => libsql::Value::Null,
            Value::Boolean(b) => libsql::Value::Integer(*b as i64),
            Value::Integer(i) => libsql::Value::Integer(*i),
            Value::Real(f) => libsql::Value::Real(*f),
            Value::Text(s) => libsql::Value::Text(s.clone()),
        }
    }
}

#[async_trait]
impl Sink for SqliteSink {
    async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
        schema.validate()?;
        let table = quote_ident(&schema.name);
        let columns: Vec<String> = schema
            .columns
            .iter()
            .map(|c| format!("{} {}", quote_ident(&c.name), Self::declared_type(c.ty)))
            .collect();
        let keys: Vec<String> = schema.key.iter().map(|k| quote_ident(k)).collect();
        // A unique index, not a primary key, because key values may be NULL.
        self.conn
            .execute(
                &format!(
                    "CREATE TABLE IF NOT EXISTS {table} ({})",
                    columns.join(", ")
                ),
                (),
            )
            .await
            .map_err(backend)?;
        self.conn
            .execute(
                &format!(
                    "CREATE UNIQUE INDEX IF NOT EXISTS {} ON {table} ({})",
                    quote_ident(&format!("{}__key", schema.name)),
                    keys.join(", ")
                ),
                (),
            )
            .await
            .map_err(backend)?;

        let mut rows = self
            .conn
            .query(
                "SELECT name, type FROM pragma_table_info(?1)",
                params![schema.name.clone()],
            )
            .await
            .map_err(backend)?;
        let mut existing = Vec::new();
        while let Some(row) = rows.next().await.map_err(backend)? {
            let name: String = row.get(0).map_err(backend)?;
            let ty: String = row.get(1).map_err(backend)?;
            existing.push((name, ty.to_ascii_uppercase()));
        }
        let expected: Vec<(String, String)> = schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), Self::declared_type(c.ty).to_string()))
            .collect();
        // A view can gain columns, always after the ones it had.
        let Some(added) = expected.strip_prefix(existing.as_slice()) else {
            return Err(SinkError::Layout(format!(
                "table {} exists with different columns than the view",
                schema.name
            )));
        };
        for (name, ty) in added {
            self.conn
                .execute(
                    &format!("ALTER TABLE {table} ADD COLUMN {} {ty}", quote_ident(name)),
                    (),
                )
                .await
                .map_err(backend)?;
        }
        Ok(())
    }

    async fn position(&self, view: &str) -> Result<u64, SinkError> {
        let mut rows = self
            .conn
            .query(
                &format!("SELECT batch FROM {POSITIONS} WHERE view = ?1"),
                params![view],
            )
            .await
            .map_err(backend)?;
        match rows.next().await.map_err(backend)? {
            Some(row) => Ok(row.get::<i64>(0).map_err(backend)? as u64),
            None => Ok(0),
        }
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

impl SqliteSink {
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
        let _one_at_a_time = self.applying.lock().await;

        // Dropping the transaction on any error below rolls everything back.
        let tx = self.conn.transaction().await.map_err(backend)?;
        if let Some(batch) = batch {
            let mut rows = tx
                .query(
                    &format!("SELECT batch FROM {POSITIONS} WHERE view = ?1"),
                    params![schema.name.clone()],
                )
                .await
                .map_err(backend)?;
            if let Some(row) = rows.next().await.map_err(backend)? {
                if batch <= row.get::<i64>(0).map_err(backend)? as u64 {
                    return Ok(());
                }
            }
        }

        let table = quote_ident(&schema.name);
        let key_columns: Vec<&str> = schema.key.iter().map(String::as_str).collect();
        // `IS` rather than `=`, so that NULL keys match each other.
        let matches: Vec<String> = key_columns
            .iter()
            .enumerate()
            .map(|(i, k)| format!("{} IS ?{}", quote_ident(k), i + 1))
            .collect();
        let delete = tx
            .prepare(&format!(
                "DELETE FROM {table} WHERE {}",
                matches.join(" AND ")
            ))
            .await
            .map_err(backend)?;
        for key in &plan.deletes {
            delete
                .execute(params_from_iter(key.iter().map(Self::param)))
                .await
                .map_err(backend)?;
            delete.reset();
        }

        let names: Vec<String> = schema
            .columns
            .iter()
            .map(|c| quote_ident(&c.name))
            .collect();
        let marks: Vec<String> = (1..=names.len()).map(|i| format!("?{i}")).collect();
        let insert = tx
            .prepare(&format!(
                "INSERT INTO {table} ({}) VALUES ({})",
                names.join(", "),
                marks.join(", ")
            ))
            .await
            .map_err(backend)?;
        for row in &plan.inserts {
            insert
                .execute(params_from_iter(row.iter().map(Self::param)))
                .await
                .map_err(backend)?;
            insert.reset();
        }

        if let Some(batch) = batch {
            tx.execute(
                &format!(
                    "INSERT INTO {POSITIONS} (view, batch) VALUES (?1, ?2) \
                     ON CONFLICT (view) DO UPDATE SET batch = EXCLUDED.batch"
                ),
                params![schema.name.clone(), batch as i64],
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

    #[async_trait]
    impl Inspect for SqliteSink {
        async fn rows(&self, schema: &ViewSchema) -> Vec<Vec<Value>> {
            let names: Vec<String> = schema
                .columns
                .iter()
                .map(|c| quote_ident(&c.name))
                .collect();
            let mut rows = self
                .conn
                .query(
                    &format!(
                        "SELECT {} FROM {}",
                        names.join(", "),
                        quote_ident(&schema.name)
                    ),
                    (),
                )
                .await
                .unwrap();
            let mut out = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                let values = schema
                    .columns
                    .iter()
                    .enumerate()
                    .map(
                        |(i, column)| match (column.ty, row.get_value(i as i32).unwrap()) {
                            (_, libsql::Value::Null) => Value::Null,
                            (ColumnType::Boolean, libsql::Value::Integer(n)) => {
                                Value::Boolean(n != 0)
                            }
                            (_, libsql::Value::Integer(n)) => Value::Integer(n),
                            (_, libsql::Value::Real(f)) => Value::Real(f),
                            (_, libsql::Value::Text(s)) => Value::Text(s),
                            (_, other) => panic!("unexpected {other:?}"),
                        },
                    )
                    .collect();
                out.push(values);
            }
            out
        }
    }

    c2s_core::sink_contract_tests!(|| async { Some(SqliteSink::open(":memory:").await.unwrap()) });

    /// The position is stored in the file, so a reopened sink carries on from it.
    #[tokio::test]
    async fn position_survives_reopening() {
        let dir = std::env::temp_dir().join(format!("c2s-sqlite-sink-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("out.sqlite");
        let schema = ViewSchema {
            name: "v".into(),
            columns: vec![c2s_core::Column {
                name: "id".into(),
                ty: ColumnType::Text,
            }],
            key: vec!["id".into()],
        };
        {
            let sink = SqliteSink::open(&path).await.unwrap();
            sink.prepare(&schema).await.unwrap();
            sink.apply(&schema, 3, &[Change::Insert(vec![Value::Text("a".into())])])
                .await
                .unwrap();
        }
        let sink = SqliteSink::open(&path).await.unwrap();
        sink.prepare(&schema).await.unwrap();
        assert_eq!(sink.position("v").await.unwrap(), 3);
        assert_eq!(sink.rows(&schema).await, [vec![Value::Text("a".into())]]);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
