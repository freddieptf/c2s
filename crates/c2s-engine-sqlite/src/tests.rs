//! Behaviour tests for the SQLite sink, driven through the public `Sink` trait.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use c2s_sink::config::Config;
use c2s_sink::*;
use serde_json::{json, Value};

use super::*;

type DocStore = Arc<Mutex<HashMap<(String, String), Value>>>;

/// Stands in for CouchDB `_bulk_get`: serves exactly the revision asked for.
struct TestClient {
    docs: DocStore,
}

#[async_trait]
impl Remote for TestClient {
    type Error = reqwest::Error;

    async fn get_changes(
        &self,
        _since: Option<String>,
        _selector: Option<String>,
    ) -> Result<Changeset, Self::Error> {
        unreachable!("the sink never reads the changes feed")
    }

    async fn get_docs(&self, refs: Vec<DocRef>) -> Result<Vec<Value>, Self::Error> {
        let docs = self.docs.lock().unwrap();
        Ok(refs
            .into_iter()
            .map(|r| docs[&(r.id, r.rev)].clone())
            .collect())
    }
}

#[derive(Clone)]
enum Op {
    /// id, place of death, date of death
    Put(&'static str, Option<&'static str>, Option<&'static str>),
    Delete(&'static str),
}
use Op::{Delete, Put};

const FEED: &str = "death_report";

struct Harness {
    db: Sqlite,
    docs: DocStore,
    batch: u64,
    rev: u64,
}

impl Harness {
    async fn new(views: &[&View]) -> Self {
        let docs = DocStore::default();
        let client: Arc<Box<dyn Remote<Error = reqwest::Error>>> =
            Arc::new(Box::new(TestClient { docs: docs.clone() }));
        let db = Sqlite::new(":memory:", client).await.unwrap();
        for view in views {
            db.create_view(view).await.unwrap();
        }
        Harness {
            db,
            docs,
            batch: 0,
            rev: 0,
        }
    }

    /// Records one batch from a feed, without applying it.
    async fn log_to(&mut self, feed: &str, ops: &[Op]) -> u64 {
        self.batch += 1;
        let mut changes = Vec::new();
        for op in ops {
            self.rev += 1;
            let rev = format!("{}-x", self.rev);
            let (id, deleted, doc) = match op {
                // reported_date is fixed per document, as in real reports:
                // editing a report does not change when it was reported.
                Put(id, place, date) => (
                    *id,
                    None,
                    json!({"_id": id, "_rev": rev, "reported_date": 1000, "fields": {
                        "patient_id": format!("p-{id}"),
                        "group_death": {"place_of_death": place, "date_of_death": date},
                    }}),
                ),
                // A CouchDB tombstone carries no body.
                Delete(id) => (
                    *id,
                    Some(true),
                    json!({"_id": id, "_rev": rev, "_deleted": true}),
                ),
            };
            self.docs
                .lock()
                .unwrap()
                .insert((id.to_string(), rev.clone()), doc);
            changes.push(Change {
                id: id.to_string(),
                rev,
                deleted,
            });
        }
        let changeset = Changeset {
            seq: self.batch.to_string(),
            changes,
        };
        self.db
            .log_change("log", self.batch, feed, changeset)
            .await
            .unwrap();
        self.batch
    }

    async fn log(&mut self, ops: &[Op]) -> u64 {
        self.log_to(FEED, ops).await
    }

    /// Brings a view up to date, one batch at a time, as a handler does.
    async fn apply(&self, view: &View, upto: u64) {
        for batch in self.db.applied_batch(&view.name).await.unwrap() + 1..=upto {
            self.db.apply_changes(batch, FEED, view).await.unwrap();
        }
    }

    async fn run(&mut self, view: &View, ops: &[Op]) {
        let batch = self.log(ops).await;
        self.apply(view, batch).await;
    }

    /// Every row of a view as a JSON array, without the hidden row count,
    /// ordered by the key.
    async fn rows(&self, view: &View) -> Vec<Value> {
        let (columns, key) = Sqlite::table_layout(view);
        let mut cols: Vec<String> = columns.into_iter().map(|(name, _)| name).collect();
        cols.retain(|c| c != "_rows");
        // Aggregate tables list keys first; show them last, after the totals.
        if let ViewKind::Aggregate { group_by, .. } = &view.kind {
            cols.rotate_left(group_by.len());
        }
        let query = format!(
            "SELECT json_array({}) FROM {} ORDER BY {}",
            cols.join(", "),
            view.name,
            key.join(", ")
        );
        let mut rows = self.db.conn.query(&query, ()).await.unwrap();
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            let text: String = row.get(0).unwrap();
            out.push(serde_json::from_str(&text).unwrap());
        }
        out
    }
}

/// Parses `views` against one feed with the fields the tests use.
fn parse_views(views: &str) -> Result<Vec<(String, View)>, String> {
    let yaml = format!(
        r#"
id: test
feeds:
  - id: death_report
    selector: "{{}}"
    fields:
      - {{name: id, expr: "doc->>'_id'", type: TEXT}}
      - {{name: patient_id, expr: "doc->'fields'->>'patient_id'", type: TEXT}}
      - {{name: place_of_death, expr: "doc->'fields'->'group_death'->>'place_of_death'", type: TEXT}}
      - {{name: date_of_death, expr: "doc->'fields'->'group_death'->>'date_of_death'", type: TIMESTAMP}}
views:
{views}"#
    );
    let config: Config = serde_yml::from_str(&yaml).map_err(|e| e.to_string())?;
    config.views()
}

fn view(yaml: &str) -> View {
    parse_views(yaml).unwrap().remove(0).1
}

/// Columns: id, place_of_death, date_of_death
fn copy_view() -> View {
    view(
        "
  - name: death_report
    from: death_report
    fields: [id, place_of_death, date_of_death]
    key: [id]
",
    )
}

/// Columns: home_deaths, hf_deaths, month
fn aggr_view() -> View {
    view(
        "
  - name: death_report_aggr
    from: death_report
    group_by:
      - {name: month, expr: \"strftime('%Y-%m', date_of_death)\"}
    aggregates:
      - {name: home_deaths, count: patient_id, where: \"place_of_death = 'home'\"}
      - {name: hf_deaths, count: patient_id, where: \"place_of_death = 'health_facility'\"}
",
    )
}

/// Columns: total, deaths, place. The month of death stands in for a number.
fn sum_view() -> View {
    view(
        "
  - name: by_place
    from: death_report
    group_by:
      - {name: place, expr: place_of_death}
    aggregates:
      - {name: total, sum: \"CAST(strftime('%m', date_of_death) AS INTEGER)\"}
      - {name: deaths, count: id}
",
    )
}

const HOME: Option<&str> = Some("home");
const HF: Option<&str> = Some("health_facility");
const JAN: Option<&str> = Some("2026-01-10");
const FEB: Option<&str> = Some("2026-02-10");

#[tokio::test]
async fn db_is_setup() {
    let h = Harness::new(&[]).await;
    h.db.conn.query("SELECT * FROM log", ()).await.unwrap();
    h.db.conn.query("SELECT * FROM doc", ()).await.unwrap();
}

#[tokio::test]
async fn copy_inserts_one_row_per_document() {
    let t = copy_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN), Put("b", HF, FEB)]).await;
    assert_eq!(
        h.rows(&t).await,
        [
            json!(["a", "home", "2026-01-10"]),
            json!(["b", "health_facility", "2026-02-10"])
        ]
    );
}

#[tokio::test]
async fn copy_applies_updates_from_later_batches() {
    let t = copy_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN)]).await;
    h.run(&t, &[Put("a", HF, FEB)]).await;
    assert_eq!(
        h.rows(&t).await,
        [json!(["a", "health_facility", "2026-02-10"])]
    );
}

#[tokio::test]
async fn copy_takes_the_last_revision_within_a_batch() {
    let t = copy_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN), Put("a", HF, FEB)]).await;
    assert_eq!(
        h.rows(&t).await,
        [json!(["a", "health_facility", "2026-02-10"])]
    );
}

#[tokio::test]
async fn copy_removes_deleted_documents() {
    let t = copy_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN), Put("b", HF, FEB)]).await;
    h.run(&t, &[Delete("a")]).await;
    h.run(&t, &[Put("c", HOME, JAN), Delete("c")]).await;
    assert_eq!(
        h.rows(&t).await,
        [json!(["b", "health_facility", "2026-02-10"])]
    );
}

#[tokio::test]
async fn copy_lagging_handler_replays_in_order_and_is_idempotent() {
    let t = copy_view();
    let mut h = Harness::new(&[&t]).await;
    let first = h.log(&[Put("a", HOME, JAN)]).await;
    let second = h.log(&[Put("a", HF, FEB)]).await;

    h.apply(&t, first).await;
    assert_eq!(h.rows(&t).await, [json!(["a", "home", "2026-01-10"])]);

    h.apply(&t, second).await;
    h.apply(&t, second).await;
    assert_eq!(
        h.rows(&t).await,
        [json!(["a", "health_facility", "2026-02-10"])]
    );
}

#[tokio::test]
async fn aggregate_counts_by_group() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(
        &t,
        &[
            Put("a", HOME, JAN),
            Put("b", HOME, JAN),
            Put("c", HF, JAN),
            Put("d", HF, FEB),
        ],
    )
    .await;
    assert_eq!(
        h.rows(&t).await,
        [json!([2, 1, "2026-01"]), json!([0, 1, "2026-02"])]
    );
}

#[tokio::test]
async fn aggregate_accumulates_across_batches() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN)]).await;
    h.run(&t, &[Put("b", HOME, JAN), Put("c", HF, FEB)]).await;
    assert_eq!(
        h.rows(&t).await,
        [json!([2, 0, "2026-01"]), json!([0, 1, "2026-02"])]
    );
}

#[tokio::test]
async fn aggregate_moves_updated_documents_between_groups() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN), Put("b", HOME, JAN)]).await;
    h.run(&t, &[Put("a", HF, JAN)]).await;
    assert_eq!(h.rows(&t).await, [json!([1, 1, "2026-01"])]);

    h.run(&t, &[Put("a", HF, FEB)]).await;
    assert_eq!(
        h.rows(&t).await,
        [json!([1, 0, "2026-01"]), json!([0, 1, "2026-02"])]
    );
}

#[tokio::test]
async fn aggregate_counts_a_document_once_per_batch() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN), Put("a", HOME, FEB)]).await;
    assert_eq!(h.rows(&t).await, [json!([1, 0, "2026-02"])]);
}

#[tokio::test]
async fn aggregate_subtracts_deletions_and_drops_empty_groups() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(
        &t,
        &[Put("a", HOME, JAN), Put("b", HF, JAN), Put("c", HF, FEB)],
    )
    .await;
    h.run(&t, &[Delete("a"), Delete("c")]).await;
    assert_eq!(h.rows(&t).await, [json!([0, 1, "2026-01"])]);
}

#[tokio::test]
async fn aggregate_lagging_handler_ignores_later_batches_and_is_idempotent() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    let first = h.log(&[Put("a", HOME, JAN)]).await;
    let second = h.log(&[Put("a", HOME, FEB), Put("b", HF, JAN)]).await;

    h.apply(&t, first).await;
    assert_eq!(h.rows(&t).await, [json!([1, 0, "2026-01"])]);

    h.apply(&t, second).await;
    h.apply(&t, second).await;
    assert_eq!(
        h.rows(&t).await,
        [json!([0, 1, "2026-01"]), json!([1, 0, "2026-02"])]
    );
}

#[tokio::test]
async fn aggregate_keeps_a_single_row_for_a_null_group() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, None)]).await;
    h.run(&t, &[Put("b", HOME, None)]).await;
    assert_eq!(h.rows(&t).await, [json!([2, 0, null])]);
}

#[tokio::test]
async fn aggregate_ignores_other_feeds() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    // Apply the other feed to another view, so that its documents are stored and
    // only the feed filter can keep them out of the aggregate.
    let mut other = copy_view();
    other.name = "other_copy".into();
    h.db.create_view(&other).await.unwrap();
    let first = h.log_to("other_feed", &[Put("z", HOME, JAN)]).await;
    h.db.apply_changes(first, "other_feed", &other)
        .await
        .unwrap();

    h.run(&t, &[Put("a", HOME, JAN)]).await;
    assert_eq!(h.rows(&t).await, [json!([1, 0, "2026-01"])]);
}

#[tokio::test]
async fn sum_follows_updates_and_deletions() {
    let t = sum_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN), Put("b", HOME, FEB)]).await;
    assert_eq!(h.rows(&t).await, [json!([3, 2, "home"])]);

    h.run(&t, &[Put("a", HOME, FEB)]).await;
    assert_eq!(h.rows(&t).await, [json!([4, 2, "home"])]);

    h.run(&t, &[Delete("a")]).await;
    assert_eq!(h.rows(&t).await, [json!([2, 1, "home"])]);
}

#[tokio::test]
async fn group_stays_while_it_has_documents_even_at_zero() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", None, JAN)]).await;
    assert_eq!(h.rows(&t).await, [json!([0, 0, "2026-01"])]);
    h.run(&t, &[Delete("a")]).await;
    assert_eq!(h.rows(&t).await, Vec::<Value>::new());
}

#[tokio::test]
async fn copy_moves_the_row_when_its_key_changes() {
    let t = view(
        "
  - name: by_date
    from: death_report
    fields: [id, date_of_death]
    key: [id, date_of_death]
",
    );
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN)]).await;
    h.run(&t, &[Put("a", HOME, FEB)]).await;
    assert_eq!(h.rows(&t).await, [json!(["a", "2026-02-10"])]);
}

#[tokio::test]
async fn batches_cannot_be_skipped() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.log(&[Put("a", HOME, JAN)]).await;
    let second = h.log(&[Put("b", HOME, JAN)]).await;
    assert!(h.db.apply_changes(second, FEED, &t).await.is_err());
    assert_eq!(h.db.applied_batch(&t.name).await.unwrap(), 0);
}

#[tokio::test]
async fn a_failed_batch_changes_nothing_and_can_be_retried() {
    let t = aggr_view();
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN)]).await;
    let second = h.log(&[Put("b", HOME, JAN)]).await;

    // Fail at the last step, after the totals have been updated.
    h.db.conn
        .execute(
            "CREATE TRIGGER fail BEFORE INSERT ON sequences
             BEGIN SELECT RAISE(ABORT, 'injected'); END",
            (),
        )
        .await
        .unwrap();
    assert!(h.db.apply_changes(second, FEED, &t).await.is_err());
    assert_eq!(h.rows(&t).await, [json!([1, 0, "2026-01"])]);
    assert_eq!(h.db.applied_batch(&t.name).await.unwrap(), 1);

    h.db.conn.execute("DROP TRIGGER fail", ()).await.unwrap();
    h.apply(&t, second).await;
    assert_eq!(h.rows(&t).await, [json!([2, 0, "2026-01"])]);
}

#[tokio::test]
async fn view_position_does_not_overwrite_the_feed_position() {
    let t = copy_view();
    assert_eq!(t.name, FEED);
    let mut h = Harness::new(&[&t]).await;
    h.run(&t, &[Put("a", HOME, JAN)]).await;
    h.log(&[Put("b", HOME, JAN)]).await;
    assert_eq!(h.db.get_sequence(FEED).await.unwrap(), "2");
    assert_eq!(h.db.applied_batch(FEED).await.unwrap(), 1);
}

#[tokio::test]
async fn a_table_with_other_columns_is_rejected() {
    let h = Harness::new(&[]).await;
    h.db.conn
        .execute("CREATE TABLE death_report_aggr (home_deaths INTEGER)", ())
        .await
        .unwrap();
    assert!(h.db.create_view(&aggr_view()).await.is_err());
}

#[test]
fn config_rejects_what_cannot_be_maintained() {
    let aggr = |aggregate: &str| {
        parse_views(&format!(
            "
  - name: v
    from: death_report
    group_by: [{{name: place, expr: place_of_death}}]
    aggregates: [{aggregate}]
"
        ))
    };
    assert!(aggr("{name: n, count: id}").is_ok());
    assert!(aggr("{name: n, max: id}").is_err());
    assert!(aggr("{name: n, count: id, sum: id}").is_err());
    assert!(aggr("{name: n}").is_err());
    assert!(aggr("{name: place, count: id}").is_err());
    assert!(aggr("{name: _rows, count: id}").is_err());

    let copy =
        |from: &str, rest: &str| parse_views(&format!("  - {{name: v, from: {from}, {rest}}}"));
    assert!(copy("death_report", "key: [id]").is_ok());
    assert!(copy("nothing", "key: [id]").is_err());
    assert!(copy("death_report", "key: []").is_err());
    assert!(copy("death_report", "key: [id], fields: [nope]").is_err());
}

/// The shipped config, run end to end through the sink.
#[tokio::test]
async fn stream_yml_views_work() {
    let config: Config = serde_yml::from_str(include_str!("../../../stream.yml")).unwrap();
    let views: Vec<View> = config.views().unwrap().into_iter().map(|v| v.1).collect();
    let [copy, aggr] = views.as_slice() else {
        panic!("expected two views");
    };
    let mut h = Harness::new(&[copy, aggr]).await;
    let batch = h.log(&[Put("a", HOME, JAN), Put("b", HF, JAN)]).await;
    h.apply(copy, batch).await;
    h.apply(aggr, batch).await;
    assert_eq!(h.rows(copy).await.len(), 2);
    assert_eq!(h.rows(aggr).await, [json!([1, 1, "2026-01"])]);
}

/// Random creates, edits and deletes, checked after every batch against totals
/// computed independently in Rust.
#[tokio::test]
async fn copy_and_aggregate_match_a_reference_model() {
    let copy = copy_view();
    let aggr = aggr_view();
    let sum = sum_view();

    for seed in 1..=20u64 {
        let mut state = seed;
        let mut random = move |n: usize| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 33) as usize % n
        };
        let mut h = Harness::new(&[&copy, &aggr, &sum]).await;
        let mut model = BTreeMap::new();

        for step in 0..15 {
            let mut ops = Vec::new();
            for _ in 0..1 + random(5) {
                let id = ["a", "b", "c", "d", "e", "f"][random(6)];
                if random(4) == 0 {
                    model.remove(id);
                    ops.push(Delete(id));
                } else {
                    let place = [HOME, HF, None][random(3)];
                    let date = [JAN, FEB, None][random(3)];
                    model.insert(id, (place, date));
                    ops.push(Put(id, place, date));
                }
            }
            let batch = h.log(&ops).await;
            h.apply(&copy, batch).await;
            h.apply(&aggr, batch).await;
            // Left behind at times, to replay several batches at once.
            if step % 4 == 3 || step == 14 {
                h.apply(&sum, batch).await;
                let mut places: BTreeMap<Option<&str>, (u64, u64)> = BTreeMap::new();
                for (place, date) in model.values() {
                    let totals = places.entry(*place).or_default();
                    totals.0 += date.map_or(0, |d| d[5..7].parse().unwrap());
                    totals.1 += 1;
                }
                let expected: Vec<Value> = places
                    .iter()
                    .map(|(place, (total, deaths))| json!([total, deaths, place]))
                    .collect();
                assert_eq!(h.rows(&sum).await, expected, "seed {seed} step {step}");
            }

            let expected: Vec<Value> = model
                .iter()
                .map(|(id, (place, date))| json!([id, place, date]))
                .collect();
            assert_eq!(h.rows(&copy).await, expected, "seed {seed} step {step}");

            // Keyed by month; None sorts first, as NULL does in SQLite.
            let mut months: BTreeMap<Option<&str>, (u64, u64)> = BTreeMap::new();
            for (place, date) in model.values() {
                let totals = months.entry(date.map(|d| &d[..7])).or_default();
                totals.0 += u64::from(*place == HOME);
                totals.1 += u64::from(*place == HF);
            }
            let expected: Vec<Value> = months
                .iter()
                .map(|(month, (home, hf))| json!([home, hf, month]))
                .collect();
            assert_eq!(h.rows(&aggr).await, expected, "seed {seed} step {step}");
        }
    }
}
