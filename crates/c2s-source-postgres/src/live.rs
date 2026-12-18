//! Tests against a real server, which needs `wal_level=logical`. Set
//! `PG_SOURCE_TEST_URL`, for example `postgres://postgres:test@127.0.0.1:55434/postgres`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use c2s_core::{Connection, DocChange, Endpoint, SecretRef, TlsFiles};
use serde_json::{json, Value};

use super::*;

static NEXT: AtomicU32 = AtomicU32::new(0);

fn connection() -> Option<Connection> {
    std::env::var("PG_SOURCE_TEST_URL").ok()?;
    Some(Connection {
        endpoint: Endpoint {
            url: SecretRef::Env("PG_SOURCE_TEST_URL".into()),
            user: None,
            password: None,
        },
        tls: TlsFiles::default(),
    })
}

/// A schema, a table and a slot of their own.
struct Fixture {
    admin: Arc<Client>,
    connection: Connection,
    table: Table,
    schema: String,
}

impl Fixture {
    /// A table `docs(id <id_type> primary key, doc jsonb, note text)`.
    async fn new(id_type: &str) -> Option<Self> {
        let connection = connection()?;
        let n = format!(
            "{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        );
        let schema = format!("src_{n}");
        let admin = open(&connection).await.unwrap();
        admin
            .batch_execute(&format!(
                "CREATE SCHEMA {schema};
                 CREATE TABLE {schema}.docs (id {id_type} PRIMARY KEY, doc jsonb, note text)"
            ))
            .await
            .unwrap();
        let table = Table {
            name: format!("{schema}.docs"),
            id_column: "id".into(),
            doc_column: "doc".into(),
            slot: format!("c2s_test_{n}"),
        };
        Some(Self {
            admin,
            connection,
            table,
            schema,
        })
    }

    async fn source(&self, selector: &str, limit: u32) -> PostgresSource {
        PostgresSource::connect(&self.connection, self.table.clone(), selector)
            .await
            .unwrap()
            .limit(limit)
    }

    async fn run(&self, sql: &str) {
        self.admin.batch_execute(sql).await.unwrap();
    }

    fn name(&self) -> String {
        format!("{}.docs", self.schema)
    }

    async fn done(self) {
        let slot = self.table.slot.clone();
        let _ = self
            .admin
            .query(
                "SELECT pg_drop_replication_slot($1::name) FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot.as_str()],
            )
            .await;
        let _ = self
            .admin
            .batch_execute(&format!(
                "DROP PUBLICATION IF EXISTS {}; DROP SCHEMA {} CASCADE",
                self.table.slot, self.schema
            ))
            .await;
    }
}

fn fold(into: &mut BTreeMap<String, Value>, changes: Vec<DocChange>) {
    for change in changes {
        match change.deleted {
            true => into.remove(&change.id),
            false => into.insert(change.id, change.doc),
        };
    }
}

fn ids(changes: &[DocChange]) -> Vec<&str> {
    changes.iter().map(|c| c.id.as_str()).collect()
}

#[tokio::test]
async fn inserts_updates_and_deletes_arrive_and_the_filter_applies() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source(r#"{"type": "item"}"#, 100).await;
    let start = source.first_position().await.unwrap();
    let t = f.name();
    f.run(&format!(
        "INSERT INTO {t} VALUES ('a', '{{\"type\":\"item\",\"n\":1}}'), ('b', '{{\"type\":\"other\"}}'),
                                ('c', '{{\"type\":\"item\",\"n\":1}}');
         UPDATE {t} SET doc = '{{\"type\":\"item\",\"n\":2}}' WHERE id = 'a';
         DELETE FROM {t} WHERE id = 'c'"
    ))
    .await;
    let batch = source.changes(&start).await.unwrap();
    let mut seen = BTreeMap::new();
    fold(&mut seen, batch.changes);
    assert_eq!(
        seen,
        BTreeMap::from([("a".to_string(), json!({"_id": "a", "type": "item", "n": 2}))])
    );
    f.done().await;
}

#[tokio::test]
async fn the_next_request_continues_and_the_server_is_told_what_was_applied() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 100).await;
    let start = source.first_position().await.unwrap();
    let t = f.name();
    f.run(&format!("INSERT INTO {t} VALUES ('a', '{{}}')"))
        .await;
    let first = source.changes(&start).await.unwrap();
    assert_eq!(ids(&first.changes), ["a"]);
    f.run(&format!("INSERT INTO {t} VALUES ('b', '{{}}')"))
        .await;
    let second = source.changes(&first.seq).await.unwrap();
    assert_eq!(ids(&second.changes), ["b"]);
    // Nothing more: an empty batch whose position still works.
    let idle = source.changes(&second.seq).await.unwrap();
    assert!(idle.changes.is_empty());
    f.run(&format!("INSERT INTO {t} VALUES ('c', '{{}}')"))
        .await;
    assert_eq!(
        ids(&source.changes(&idle.seq).await.unwrap().changes),
        ["c"]
    );
    // Asking does not confirm anything: the slot still holds what came before.
    let confirmed = |f: &Fixture| {
        let admin = f.admin.clone();
        let slot = f.table.slot.clone();
        async move {
            let text: String = admin
                .query_one(
                    "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot.as_str()],
                )
                .await
                .unwrap()
                .get(0);
            lsn::parse(&text).unwrap()
        }
    };
    let before = confirmed(&f).await;
    assert!(before < lsn::parse(&second.seq).unwrap());
    // Told that `second.seq` is stored, the slot lets go of what came before.
    source.confirmer().done(&second.seq).await;
    assert!(confirmed(&f).await >= lsn::parse(&second.seq).unwrap());
    f.done().await;
}

#[tokio::test]
async fn a_change_that_is_not_yet_applied_is_given_again() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 100).await;
    let start = source.first_position().await.unwrap();
    f.run(&format!("INSERT INTO {} VALUES ('a', '{{}}')", f.name()))
        .await;
    // The engine stopped before applying the batch, so it asks from where it was.
    assert_eq!(ids(&source.changes(&start).await.unwrap().changes), ["a"]);
    assert_eq!(ids(&source.changes(&start).await.unwrap().changes), ["a"]);
    f.done().await;
}

#[tokio::test]
async fn revisions_grow_with_each_change() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 100).await;
    let start = source.first_position().await.unwrap();
    let t = f.name();
    f.run(&format!("INSERT INTO {t} VALUES ('a', '{{\"n\":1}}')"))
        .await;
    f.run(&format!("UPDATE {t} SET doc = '{{\"n\":2}}'")).await;
    f.run(&format!("DELETE FROM {t}")).await;
    let batch = source.changes(&start).await.unwrap();
    let numbers: Vec<i64> = batch
        .changes
        .iter()
        .map(|c| c.rev.split('-').next().unwrap().parse().unwrap())
        .collect();
    assert_eq!(numbers.len(), 3);
    assert!(numbers.windows(2).all(|w| w[0] < w[1]), "{numbers:?}");
    f.done().await;
}

/// A large value that an update leaves alone is not in the stream. The reader
/// fetches it.
#[tokio::test]
async fn a_large_document_an_update_did_not_touch_is_fetched() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 100).await;
    let start = source.first_position().await.unwrap();
    let t = f.name();
    f.run(&format!(
        "INSERT INTO {t} SELECT 'big', jsonb_build_object('blob', (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 2000) i)), 'one';
         UPDATE {t} SET note = 'two' WHERE id = 'big'"
    ))
    .await;
    let batch = source.changes(&start).await.unwrap();
    assert_eq!(ids(&batch.changes), ["big", "big"]);
    for change in &batch.changes {
        assert_eq!(change.doc["blob"].as_str().unwrap().len(), 32 * 2000);
    }
    f.done().await;
}

#[tokio::test]
async fn a_document_that_stops_matching_is_removed_and_a_new_id_replaces_the_old() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source(r#"{"keep": true}"#, 100).await;
    let start = source.first_position().await.unwrap();
    let t = f.name();
    f.run(&format!(
        "INSERT INTO {t} VALUES ('a', '{{\"keep\":true}}'), ('b', '{{\"keep\":true}}')"
    ))
    .await;
    let first = source.changes(&start).await.unwrap();
    f.run(&format!(
        "UPDATE {t} SET doc = '{{\"keep\":false}}' WHERE id = 'a';
         UPDATE {t} SET id = 'b2' WHERE id = 'b'"
    ))
    .await;
    let mut seen = BTreeMap::new();
    fold(&mut seen, first.changes);
    let second = source.changes(&first.seq).await.unwrap();
    fold(&mut seen, second.changes);
    assert_eq!(
        seen,
        BTreeMap::from([("b2".to_string(), json!({"_id": "b2", "keep": true}))])
    );
    f.done().await;
}

#[tokio::test]
async fn transactions_are_not_cut_and_nothing_is_lost_or_repeated() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 2).await;
    let start = source.first_position().await.unwrap();
    for n in 0..6 {
        f.run(&format!("INSERT INTO {} VALUES ('d{n}', '{{}}')", f.name()))
            .await;
    }
    f.run(&format!(
        "INSERT INTO {t} VALUES ('e0', '{{}}'), ('e1', '{{}}'), ('e2', '{{}}')",
        t = f.name()
    ))
    .await;
    let (mut position, mut got) = (start, vec![]);
    for _ in 0..20 {
        let batch = source.changes(&position).await.unwrap();
        got.extend(batch.changes.into_iter().map(|c| c.id));
        position = batch.seq;
    }
    assert_eq!(got, ["d0", "d1", "d2", "d3", "d4", "d5", "e0", "e1", "e2"]);
    f.done().await;
}

#[tokio::test]
async fn the_table_is_read_from_the_front_in_pages_by_the_order_of_the_id() {
    let Some(f) = Fixture::new("integer").await else {
        return;
    };
    let t = f.name();
    f.run(&format!(
        "INSERT INTO {t} SELECT i, jsonb_build_object('keep', i <> 4, 'n', i) FROM generate_series(1, 12) i"
    ))
    .await;
    let source = f.source(r#"{"keep": true}"#, 5).await;
    let (mut batches, task) = source.spawn_to_end("0".into(), 1);
    let mut pages = vec![];
    while let Some(batch) = batches.recv().await {
        pages.push(
            batch
                .changes
                .iter()
                .map(|c| c.id.clone())
                .collect::<Vec<_>>(),
        );
    }
    task.await.unwrap();
    // Ten before twelve, not after: ids are compared as numbers.
    assert_eq!(
        pages,
        [
            vec!["1", "2", "3", "5", "6"],
            vec!["7", "8", "9", "10", "11"],
            vec!["12"]
        ]
    );
    f.done().await;
}

#[tokio::test]
async fn a_table_that_cannot_be_followed_says_why() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let t = &f.schema;
    f.run(&format!(
        "CREATE TABLE {t}.nokey (id text, doc jsonb);
         CREATE TABLE {t}.twokeys (id text, other text, doc jsonb, PRIMARY KEY (id, other));
         CREATE TABLE {t}.plain (id text PRIMARY KEY, doc text)"
    ))
    .await;
    let attempt = |name: String, doc: &str| {
        let table = Table {
            name,
            id_column: "id".into(),
            doc_column: doc.into(),
            slot: "unused".into(),
        };
        let connection = f.connection.clone();
        async move {
            PostgresSource::connect(&connection, table, "{}")
                .await
                .err()
                .map(|e| e.to_string())
        }
    };
    let message = attempt(format!("{t}.nokey"), "doc").await.expect("refused");
    assert!(message.contains("primary key"), "{message}");
    let message = attempt(format!("{t}.twokeys"), "doc")
        .await
        .expect("refused");
    assert!(message.contains("primary key"), "{message}");
    let message = attempt(format!("{t}.plain"), "doc").await.expect("refused");
    assert!(message.contains("jsonb"), "{message}");
    let message = attempt(format!("{t}.docs"), "nope").await.expect("refused");
    assert!(message.contains("no column nope"), "{message}");
    let message = attempt(format!("{t}.missing"), "doc")
        .await
        .expect("refused");
    assert!(message.contains("missing"), "{message}");
    f.done().await;
}

#[tokio::test]
async fn a_truncated_table_is_reported() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 100).await;
    let start = source.first_position().await.unwrap();
    f.run(&format!(
        "INSERT INTO {t} VALUES ('a', '{{}}'); TRUNCATE {t}",
        t = f.name()
    ))
    .await;
    let message = source.changes(&start).await.unwrap_err().to_string();
    assert!(message.contains("truncated"), "{message}");
    f.done().await;
}

#[tokio::test]
async fn starting_again_replaces_the_slot_that_was_left() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 100).await;
    let first = source.first_position().await.unwrap();
    f.run(&format!("INSERT INTO {} VALUES ('a', '{{}}')", f.name()))
        .await;
    let second = source.first_position().await.unwrap();
    // The new slot starts after what was there, so the old row is not a change.
    assert!(lsn::parse(&second).unwrap() > lsn::parse(&first).unwrap());
    assert!(source.changes(&second).await.unwrap().changes.is_empty());
    f.done().await;
}

/// A row whose id is `0` is an id like any other. The position "from the
/// front" must not be mistaken for the position after it.
#[tokio::test]
async fn a_row_with_the_id_zero_does_not_send_the_read_back_to_the_front() {
    let Some(f) = Fixture::new("integer").await else {
        return;
    };
    f.run(&format!(
        "INSERT INTO {} VALUES (0, '{{}}'), (1, '{{}}'), (2, '{{}}')",
        f.name()
    ))
    .await;
    // One row to a page, so that the first page ends on the row with id 0.
    let source = f.source("{}", 1).await;
    let (mut batches, task) = source.spawn_to_end("0".into(), 1);
    let mut got = vec![];
    let finished = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(batch) = batches.recv().await {
            got.extend(batch.changes.into_iter().map(|c| c.id));
            if got.len() > 10 {
                break;
            }
        }
    })
    .await;
    assert!(finished.is_ok(), "the read does not end");
    assert_eq!(got, ["0", "1", "2"]);
    task.abort();
    f.done().await;
}

/// A publication left from a feed that read another table is not reused.
#[tokio::test]
async fn a_publication_left_for_another_table_is_replaced() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    f.run(&format!(
        "CREATE TABLE {}.other (id text PRIMARY KEY, doc jsonb)",
        f.schema
    ))
    .await;
    // The feed read the first table, and now `table:` names the second.
    let before = f.source("{}", 100).await;
    before.first_position().await.unwrap();
    let moved = Table {
        name: format!("{}.other", f.schema),
        ..f.table.clone()
    };
    let source = PostgresSource::connect(&f.connection, moved, "{}")
        .await
        .unwrap();
    let start = source.first_position().await.unwrap();
    f.run(&format!(
        "INSERT INTO {} VALUES ('old', '{{}}'); INSERT INTO {}.other VALUES ('new', '{{}}')",
        f.name(),
        f.schema
    ))
    .await;
    assert_eq!(ids(&source.changes(&start).await.unwrap().changes), ["new"]);
    f.done().await;
}

/// The reader runs ahead of the engine. A crash then leaves the engine at the
/// position it stored, which is behind the reader's. The server must still
/// have everything after the engine's position.
#[tokio::test]
async fn a_reader_that_ran_ahead_of_the_engine_loses_nothing_when_it_restarts() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 100).await;
    let stored = source.first_position().await.unwrap();
    let t = f.name();
    f.run(&format!("INSERT INTO {t} VALUES ('a', '{{}}')"))
        .await;
    // The reader takes the first batch and goes on, as `spawn` does.
    let first = source.changes(&stored).await.unwrap();
    assert_eq!(ids(&first.changes), ["a"]);
    f.run(&format!("INSERT INTO {t} VALUES ('b', '{{}}')"))
        .await;
    let second = source.changes(&first.seq).await.unwrap();
    assert_eq!(ids(&second.changes), ["b"]);
    // The engine stored neither batch, and the process dies. The next run
    // starts from what the engine stored.
    drop(source);
    let again = f.source("{}", 100).await;
    let mut got = vec![];
    let mut position = stored;
    for _ in 0..3 {
        let batch = again.changes(&position).await.unwrap();
        got.extend(batch.changes.into_iter().map(|c| c.id));
        position = batch.seq;
    }
    assert_eq!(got, ["a", "b"]);
    f.done().await;
}

/// A quiet table on a busy server must not hold the server's log forever.
#[tokio::test]
async fn an_idle_reader_lets_the_server_go_of_the_log_once_all_is_stored() {
    let Some(f) = Fixture::new("text").await else {
        return;
    };
    let source = f.source("{}", 100).await;
    let confirmer = source.confirmer();
    let start = source.first_position().await.unwrap();
    // The table never changes, but the server's log moves on.
    f.admin
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS other_noise (n int); INSERT INTO other_noise VALUES (1)",
        )
        .await
        .unwrap();
    let idle = source.changes(&start).await.unwrap();
    assert!(idle.changes.is_empty());
    let at = lsn::parse(&idle.seq).unwrap();
    assert!(at > lsn::parse(&start).unwrap());
    // Nothing was sent, so the position is safe to confirm.
    confirmer.idle(at, 0).await;
    let text: String = f
        .admin
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&f.table.slot.as_str()],
        )
        .await
        .unwrap()
        .get(0);
    assert!(lsn::parse(&text).unwrap() >= at);
    // With a batch sent and not stored, it waits.
    let before = lsn::parse(&text).unwrap();
    confirmer.idle(at + 1000, at + 500).await;
    let again: String = f
        .admin
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&f.table.slot.as_str()],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(lsn::parse(&again).unwrap(), before);
    f.admin
        .batch_execute("DROP TABLE other_noise")
        .await
        .unwrap();
    f.done().await;
}
