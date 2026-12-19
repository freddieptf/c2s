//! Tests against a real server. Set `MONGO_TEST_URL` to the address of a
//! replica set, for example `mongodb://127.0.0.1:55017/?directConnection=true`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use c2s_core::{Connection, DocChange, Endpoint, SecretRef, TlsFiles};
use mongodb::bson::{doc, Document};
use serde_json::{json, Value};

use super::*;

static NEXT: AtomicU32 = AtomicU32::new(0);

fn connection() -> Option<Connection> {
    std::env::var("MONGO_TEST_URL").ok()?;
    Some(Connection {
        endpoint: Endpoint {
            url: SecretRef::Env("MONGO_TEST_URL".into()),
            user: None,
            password: None,
        },
        tls: TlsFiles::default(),
    })
}

/// A collection of its own, and a reader on it.
struct Fixture {
    docs: mongodb::Collection<Document>,
    source: MongoSource,
    database: mongodb::Database,
}

impl Fixture {
    async fn new(selector: &str, limit: u32) -> Option<Self> {
        let connection = connection()?;
        let name = format!(
            "c2s_test_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        );
        let client = super::client(&connection).await.unwrap();
        let database = client.database(&name);
        let source = MongoSource::connect(&connection, &name, "docs", selector)
            .await
            .unwrap()
            .limit(limit)
            .timing(Timing {
                longpoll: Duration::from_secs(2),
                ..Timing::default()
            });
        Some(Self {
            docs: database.collection("docs"),
            source,
            database,
        })
    }

    async fn done(self) {
        self.database.drop().await.unwrap();
    }
}

/// What the documents are after the changes: the engine's view of them.
fn fold(into: &mut BTreeMap<String, Value>, changes: Vec<DocChange>) {
    for change in changes {
        match change.deleted {
            true => into.remove(&change.id),
            false => into.insert(change.id, change.doc),
        };
    }
}

#[tokio::test]
async fn inserts_updates_and_deletes_arrive_and_the_filter_applies() {
    let Some(f) = Fixture::new(r#"{"type": "item"}"#, 100).await else {
        return;
    };
    let start = f.source.first_position().await.unwrap();
    f.docs
        .insert_many([
            doc! {"_id": "a", "type": "item", "n": 1},
            doc! {"_id": "b", "type": "other", "n": 1},
            doc! {"_id": "c", "type": "item", "n": 1},
        ])
        .await
        .unwrap();
    f.docs
        .update_one(doc! {"_id": "a"}, doc! {"$set": {"n": 2}})
        .await
        .unwrap();
    f.docs.delete_one(doc! {"_id": "c"}).await.unwrap();

    let mut seen = BTreeMap::new();
    let batch = f.source.changes(&start).await.unwrap();
    fold(&mut seen, batch.changes);
    assert_eq!(
        seen,
        BTreeMap::from([("a".to_string(), json!({"_id": "a", "type": "item", "n": 2}))])
    );

    // Carrying on from the position it gave, only what is new comes.
    f.docs
        .insert_one(doc! {"_id": "d", "type": "item", "n": 1})
        .await
        .unwrap();
    let batch = f.source.changes(&batch.seq).await.unwrap();
    assert_eq!(
        batch
            .changes
            .iter()
            .map(|c| c.id.as_str())
            .collect::<Vec<_>>(),
        ["d"]
    );

    // Nothing more: an empty batch, with a position that still works.
    let idle = f.source.changes(&batch.seq).await.unwrap();
    assert!(idle.changes.is_empty());
    f.docs
        .insert_one(doc! {"_id": "e", "type": "item", "n": 1})
        .await
        .unwrap();
    let after = f.source.changes(&idle.seq).await.unwrap();
    assert_eq!(
        after
            .changes
            .iter()
            .map(|c| c.id.as_str())
            .collect::<Vec<_>>(),
        ["e"]
    );
    f.done().await;
}

#[tokio::test]
async fn a_later_change_has_a_bigger_revision_number() {
    let Some(f) = Fixture::new("{}", 100).await else {
        return;
    };
    let start = f.source.first_position().await.unwrap();
    f.docs.insert_one(doc! {"_id": "a", "n": 1}).await.unwrap();
    f.docs
        .update_one(doc! {"_id": "a"}, doc! {"$set": {"n": 2}})
        .await
        .unwrap();
    let first = f.source.changes(&start).await.unwrap();
    f.docs.delete_one(doc! {"_id": "a"}).await.unwrap();
    let second = f.source.changes(&first.seq).await.unwrap();
    let numbers: Vec<i64> = first
        .changes
        .iter()
        .chain(&second.changes)
        .map(|c| c.rev.split('-').next().unwrap().parse().unwrap())
        .collect();
    assert_eq!(numbers.len(), 3);
    assert!(numbers.windows(2).all(|w| w[0] < w[1]), "{numbers:?}");
    assert!(second.changes[0].deleted);
    f.done().await;
}

/// An update to a document that is gone by the time it is looked up has no
/// body, and is skipped. The deletion that follows is what the engine needs.
#[tokio::test]
async fn an_update_of_a_document_deleted_since_is_skipped() {
    let Some(f) = Fixture::new("{}", 100).await else {
        return;
    };
    let start = f.source.first_position().await.unwrap();
    f.docs.insert_one(doc! {"_id": "a", "n": 1}).await.unwrap();
    f.docs
        .update_one(doc! {"_id": "a"}, doc! {"$set": {"n": 2}})
        .await
        .unwrap();
    f.docs.delete_one(doc! {"_id": "a"}).await.unwrap();
    let batch = f.source.changes(&start).await.unwrap();
    let mut seen = BTreeMap::new();
    fold(&mut seen, batch.changes);
    assert!(seen.is_empty());
    f.done().await;
}

#[tokio::test]
async fn a_batch_holds_at_most_the_limit_and_nothing_is_lost_or_repeated() {
    let Some(f) = Fixture::new("{}", 2).await else {
        return;
    };
    let start = f.source.first_position().await.unwrap();
    let all: Vec<Document> = (0..5).map(|n| doc! {"_id": format!("d{n}")}).collect();
    f.docs.insert_many(all).await.unwrap();
    let (mut position, mut ids) = (start, vec![]);
    while ids.len() < 5 {
        let batch = f.source.changes(&position).await.unwrap();
        assert!(batch.changes.len() <= 2 && !batch.changes.is_empty());
        ids.extend(batch.changes.into_iter().map(|c| c.id));
        position = batch.seq;
    }
    assert_eq!(ids, ["d0", "d1", "d2", "d3", "d4"]);
    assert!(f
        .source
        .changes(&position)
        .await
        .unwrap()
        .changes
        .is_empty());
    f.done().await;
}

#[tokio::test]
async fn the_collection_is_read_from_the_front_in_pages() {
    let Some(f) = Fixture::new(r#"{"keep": true}"#, 2).await else {
        return;
    };
    let all: Vec<Document> = (0..5)
        .map(|n| doc! {"_id": format!("d{n}"), "keep": n != 3})
        .collect();
    f.docs.insert_many(all).await.unwrap();
    let database = f.database.clone();
    let (mut batches, task) = f.source.spawn_to_end("0".into(), 1);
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
    assert_eq!(pages, [vec!["d0", "d1"], vec!["d2", "d4"]]);
    database.drop().await.unwrap();
}

#[tokio::test]
async fn object_ids_dates_and_numbers_become_values_a_view_can_read() {
    let Some(f) = Fixture::new("{}", 10).await else {
        return;
    };
    let id = mongodb::bson::oid::ObjectId::new();
    let when = mongodb::bson::DateTime::parse_rfc3339_str("2024-05-06T07:08:09Z").unwrap();
    f.docs
        .insert_one(doc! {"_id": id, "when": when, "n": 3_i64, "inner": {"x": 1.5}})
        .await
        .unwrap();
    let database = f.database.clone();
    let (mut batches, _task) = f.source.spawn_to_end("0".into(), 1);
    let got = batches.recv().await.unwrap().changes.remove(0);
    assert_eq!(got.id, id.to_hex());
    assert_eq!(
        got.doc,
        json!({"_id": id.to_hex(), "when": "2024-05-06T07:08:09Z", "n": 3, "inner": {"x": 1.5}})
    );
    database.drop().await.unwrap();
}

#[tokio::test]
async fn a_server_that_is_not_a_replica_set_says_so() {
    // Only meaningful where there is a standalone server to point at.
    let Ok(url) = std::env::var("MONGO_STANDALONE_URL") else {
        return;
    };
    std::env::set_var("MONGO_STANDALONE_URL", &url);
    let connection = Connection {
        endpoint: Endpoint {
            url: SecretRef::Env("MONGO_STANDALONE_URL".into()),
            user: None,
            password: None,
        },
        tls: TlsFiles::default(),
    };
    let source = MongoSource::connect(&connection, "x", "y", "{}")
        .await
        .unwrap();
    let error = source.first_position().await.unwrap_err().to_string();
    assert!(error.contains("replica set"), "{error}");
}

#[tokio::test]
async fn an_idle_poll_waits_for_the_long_poll_time() {
    let Some(f) = Fixture::new("{}", 100).await else {
        return;
    };
    let start = f.source.first_position().await.unwrap();
    let began = std::time::Instant::now();
    let batch = f.source.changes(&start).await.unwrap();
    let waited = began.elapsed();
    assert!(batch.changes.is_empty());
    assert!(
        waited >= Duration::from_millis(1500),
        "answered after {waited:?}"
    );
    f.done().await;
}

/// The string "7" and the number 7 would be one document, so a collection that
/// has both is refused, in the read and in the stream.
#[tokio::test]
async fn ids_of_two_kinds_in_one_collection_are_refused() {
    let Some(f) = Fixture::new("{}", 100).await else {
        return;
    };
    let start = f.source.first_position().await.unwrap();
    f.docs.insert_one(doc! { "_id": 7_i32 }).await.unwrap();
    let batch = f.source.changes(&start).await.unwrap();
    assert_eq!(batch.changes.len(), 1);
    assert_eq!(batch.changes[0].id, "7");
    f.docs.insert_one(doc! { "_id": "7" }).await.unwrap();
    let error = f.source.changes(&batch.seq).await.unwrap_err();
    assert!(error.to_string().contains("more than one kind"), "{error}");
    f.done().await;
}

/// A collection that already mixes ids is refused when a reader is made,
/// before anything is read. And a reader made later knows the kind of what is
/// stored, so a string id arriving in a numeric collection is caught by a
/// reader that has not seen a number itself.
#[tokio::test]
async fn the_kind_of_the_stored_ids_is_known_when_a_reader_is_made() {
    let Some(f) = Fixture::new("{}", 100).await else {
        return;
    };
    let connection = connection().unwrap();
    f.docs
        .insert_many([doc! { "_id": 1_i32 }, doc! { "_id": 2_i64 }])
        .await
        .unwrap();
    let late = MongoSource::connect(&connection, f.database.name(), "docs", "{}")
        .await
        .unwrap();
    let start = late.first_position().await.unwrap();
    f.docs.insert_one(doc! { "_id": "x" }).await.unwrap();
    let error = late.changes(&start).await.unwrap_err();
    assert!(error.to_string().contains("more than one kind"), "{error}");
    // Now the collection mixes, and a new reader says so at once.
    let error = MongoSource::connect(&connection, f.database.name(), "docs", "{}")
        .await
        .unwrap_err();
    assert!(error.to_string().contains("more than one kind"), "{error}");
    f.done().await;
}

/// The stream sends every deletion. One of a document the selector never
/// wanted, with an id of another kind, is not the feed's business and must not
/// stop it, on every restart.
#[tokio::test]
async fn the_deletion_of_a_document_that_was_never_wanted_is_left_out() {
    let Some(f) = Fixture::new(r#"{"type": "order"}"#, 100).await else {
        return;
    };
    let connection = connection().unwrap();
    f.docs
        .insert_many([
            doc! { "type": "order", "n": 1 },
            doc! { "_id": "other-1", "type": "other" },
        ])
        .await
        .unwrap();
    let source = MongoSource::connect(
        &connection,
        f.database.name(),
        "docs",
        r#"{"type": "order"}"#,
    )
    .await
    .unwrap();
    let start = source.first_position().await.unwrap();
    f.docs.delete_one(doc! { "_id": "other-1" }).await.unwrap();
    let batch = source.changes(&start).await.unwrap();
    assert!(batch.changes.is_empty(), "{:?}", batch.changes);
    // And it carries on: a deletion of a wanted document arrives.
    f.docs.delete_one(doc! { "type": "order" }).await.unwrap();
    let batch = source.changes(&batch.seq).await.unwrap();
    assert_eq!(batch.changes.len(), 1);
    assert!(batch.changes[0].deleted);
    f.done().await;
}
