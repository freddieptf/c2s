use super::*;
use c2s_core::contract::Inspect;
use c2s_core::{Endpoint, SecretRef, TlsFiles};

/// Set `MYSQL_TEST_URL` (for example `mysql://root:test@127.0.0.1:55306/c2s_test`)
/// to run these against a server. They are skipped without it.
fn from_env() -> Connection {
    Connection {
        endpoint: Endpoint {
            url: SecretRef::Env("MYSQL_TEST_URL".into()),
            user: None,
            password: None,
        },
        tls: TlsFiles::default(),
    }
}

async fn sink() -> Option<MySqlSink> {
    std::env::var("MYSQL_TEST_URL").ok()?;
    Some(MySqlSink::connect(from_env()).await.unwrap())
}

#[async_trait]
impl Inspect for MySqlSink {
    async fn rows(&self, schema: &ViewSchema) -> Vec<Vec<Value>> {
        let select: Vec<String> = schema
            .columns
            .iter()
            .map(|c| match c.ty {
                // Without the zeros a fraction has when it is not needed.
                ColumnType::Timestamp => format!(
                    "TRIM(TRAILING '.' FROM TRIM(TRAILING '0' FROM CAST({} AS CHAR)))",
                    quote(&c.name)
                ),
                _ => quote(&c.name),
            })
            .collect();
        let mut conn = self.conn().await.unwrap();
        let rows: Vec<mysql_async::Row> = conn
            .query(format!(
                "SELECT {} FROM {}",
                select.join(", "),
                quote(&schema.name)
            ))
            .await
            .unwrap();
        rows.into_iter()
            .map(|row| {
                schema
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| match c.ty {
                        ColumnType::Text | ColumnType::Timestamp => row
                            .get::<Option<String>, _>(i)
                            .unwrap()
                            .map_or(Value::Null, Value::Text),
                        ColumnType::Integer => row
                            .get::<Option<i64>, _>(i)
                            .unwrap()
                            .map_or(Value::Null, Value::Integer),
                        ColumnType::Real => row
                            .get::<Option<f64>, _>(i)
                            .unwrap()
                            .map_or(Value::Null, Value::Real),
                        ColumnType::Boolean => row
                            .get::<Option<i64>, _>(i)
                            .unwrap()
                            .map_or(Value::Null, |n| Value::Boolean(n != 0)),
                    })
                    .collect()
            })
            .collect()
    }
}

c2s_core::sink_contract_tests!(sink);

#[test]
fn names_are_quoted_with_backticks() {
    assert_eq!(quote("a"), "`a`");
    assert_eq!(quote("a`b"), "`a``b`");
}

#[test]
fn placeholders_are_grouped_per_row() {
    assert_eq!(tuples(2, 3), "(?, ?, ?), (?, ?, ?)");
    assert_eq!(tuples(1, 1), "(?)");
}

#[test]
fn a_key_of_text_gets_a_length_that_fits_an_index() {
    let types = |key: &[&str]| {
        let schema = ViewSchema {
            name: "v".into(),
            columns: key
                .iter()
                .map(|k| Column {
                    name: k.to_string(),
                    ty: ColumnType::Text,
                })
                .chain([Column {
                    name: "other".into(),
                    ty: ColumnType::Text,
                }])
                .collect(),
            key: key.iter().map(|k| k.to_string()).collect(),
        };
        schema
            .columns
            .iter()
            .map(|c| sql_type(c, &schema.key, key.len()))
            .collect::<Vec<_>>()
    };
    assert_eq!(types(&["a"]), ["VARCHAR(255)", "LONGTEXT"]);
    assert_eq!(
        types(&["a", "b", "c"]),
        ["VARCHAR(255)", "VARCHAR(255)", "VARCHAR(255)", "LONGTEXT"]
    );
    assert_eq!(types(&["a", "b", "c", "d"])[0], "VARCHAR(192)");
}

#[test]
fn an_address_without_a_database_is_refused() {
    std::env::set_var("C2S_MYSQL_NO_DB", "mysql://user:secret@127.0.0.1:3306");
    let connection = Connection {
        endpoint: Endpoint {
            url: SecretRef::Env("C2S_MYSQL_NO_DB".into()),
            user: None,
            password: None,
        },
        tls: TlsFiles::default(),
    };
    let message = open(&connection).err().unwrap().to_string();
    assert!(message.contains("no database"), "{message}");
    assert!(!message.contains("secret"));
}

#[test]
fn a_bad_address_does_not_repeat_the_password() {
    std::env::set_var("C2S_MYSQL_BAD", "notmysql://user:hunter2@host/db");
    let connection = Connection {
        endpoint: Endpoint {
            url: SecretRef::Env("C2S_MYSQL_BAD".into()),
            user: None,
            password: None,
        },
        tls: TlsFiles::default(),
    };
    let message = open(&connection).err().unwrap().to_string();
    assert!(!message.contains("hunter2"), "{message}");
}

fn text_view(name: &str) -> ViewSchema {
    ViewSchema {
        name: format!("{name}_{}", std::process::id()),
        columns: vec![
            Column {
                name: "id".into(),
                ty: ColumnType::Text,
            },
            Column {
                name: "n".into(),
                ty: ColumnType::Integer,
            },
        ],
        key: vec!["id".into()],
    }
}

fn insert(id: &str, n: i64) -> Change {
    Change::Insert(vec![Value::Text(id.into()), Value::Integer(n)])
}

/// Keys that differ in case, in accents or in trailing spaces are different
/// keys, as they are in the other sinks.
#[tokio::test]
async fn text_keys_compare_exactly() {
    let Some(sink) = sink().await else {
        return;
    };
    let schema = text_view("exact");
    sink.prepare(&schema).await.unwrap();
    let ids = ["a", "A", "a ", "á", "a\u{0}b"];
    let changes: Vec<Change> = ids
        .iter()
        .enumerate()
        .map(|(n, id)| insert(id, n as i64))
        .collect();
    sink.apply(&schema, 1, &changes).await.unwrap();
    assert_eq!(sink.rows(&schema).await.len(), ids.len());
    // Deleting one of them leaves the others.
    // A delete carries the whole old row.
    sink.apply(
        &schema,
        2,
        &[Change::Delete(vec![
            Value::Text("a".into()),
            Value::Integer(0),
        ])],
    )
    .await
    .unwrap();
    let left: Vec<String> = sink
        .rows(&schema)
        .await
        .into_iter()
        .map(|r| match &r[0] {
            Value::Text(s) => s.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(left.len(), ids.len() - 1);
    assert!(left.contains(&"A".to_string()) && left.contains(&"a ".to_string()));
}

/// A key that does not fit is refused, not cut short.
#[tokio::test]
async fn a_key_that_is_too_long_fails_the_batch() {
    let Some(sink) = sink().await else {
        return;
    };
    let schema = text_view("long");
    sink.prepare(&schema).await.unwrap();
    let error = sink
        .apply(&schema, 1, &[insert(&"x".repeat(300), 1)])
        .await
        .unwrap_err();
    assert!(matches!(error, SinkError::Backend(_)), "{error}");
    assert!(sink.rows(&schema).await.is_empty());
    assert_eq!(sink.position(&schema.name).await.unwrap(), 0);
}

/// Text that is not a key can be as long as it likes, and keeps its characters.
#[tokio::test]
async fn long_text_and_unusual_characters_round_trip() {
    let Some(sink) = sink().await else {
        return;
    };
    let schema = ViewSchema {
        name: format!("longtext_{}", std::process::id()),
        columns: vec![
            Column {
                name: "id".into(),
                ty: ColumnType::Integer,
            },
            Column {
                name: "body".into(),
                ty: ColumnType::Text,
            },
        ],
        key: vec!["id".into()],
    };
    sink.prepare(&schema).await.unwrap();
    let body = format!("{}😀é\n'\"\\`", "x".repeat(200_000));
    let row = vec![Value::Integer(1), Value::Text(body.clone())];
    sink.apply(&schema, 1, &[Change::Insert(row.clone())])
        .await
        .unwrap();
    assert_eq!(sink.rows(&schema).await, vec![row]);
}

/// A connection the server closed is replaced by the next call.
#[tokio::test]
async fn a_lost_connection_is_opened_again() {
    let (Some(sink), Some(other)) = (sink().await, sink().await) else {
        return;
    };
    let schema = text_view("lost");
    sink.prepare(&schema).await.unwrap();
    let id: u32 = sink
        .conn()
        .await
        .unwrap()
        .query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap();
    other
        .conn()
        .await
        .unwrap()
        .query_drop(format!("KILL CONNECTION {id}"))
        .await
        .unwrap();
    // Whether the call that finds it dead fails or not, the one after works.
    let _ = sink.apply(&schema, 1, &[insert("a", 1)]).await;
    sink.apply(&schema, 2, &[insert("b", 2)]).await.unwrap();
    assert!(!sink.rows(&schema).await.is_empty());
    assert_eq!(sink.position(&schema.name).await.unwrap(), 2);
}

/// Whatever mode the server is in, a key that does not fit fails the batch.
/// In a mode that is not strict, MySQL would cut it short, and two keys
/// that differ only after the cut would become one row.
#[tokio::test]
async fn a_long_key_fails_even_when_the_server_is_not_strict() {
    let Some(admin) = sink().await else {
        return;
    };
    let mut conn = admin.conn().await.unwrap();
    let before: String = conn
        .query_first("SELECT @@GLOBAL.sql_mode")
        .await
        .unwrap()
        .unwrap();
    if conn.query_drop("SET GLOBAL sql_mode = ''").await.is_err() {
        return; // not allowed to change it here
    }
    // A new connection takes the server's mode as its start.
    let sink = MySqlSink::connect(from_env()).await.unwrap();
    let schema = text_view("lax");
    let made = sink.prepare(&schema).await;
    // Cut to 255 characters it would be stored, and be the key of another row.
    let long = format!("{}A", "x".repeat(255));
    let applied = sink.apply(&schema, 1, &[insert(&long, 1)]).await;
    let rows = sink.rows(&schema).await.len();
    conn.query_drop(format!("SET GLOBAL sql_mode = '{before}'"))
        .await
        .unwrap();
    made.unwrap();
    assert!(applied.is_err(), "the keys were cut short and accepted");
    assert_eq!(rows, 0);
}
