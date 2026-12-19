use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex as StdMutex;

use async_trait::async_trait;
use c2s_core::contract::Inspect;
use c2s_core::{plan, Column, DocChange};
use c2s_core::{Connection, Endpoint, SecretRef, TlsFiles};
use serde_json::json;

use super::*;
use crate::config::{FeedKind, SinkKind};
use Value::{Integer, Null, Real, Text};

// ---- an in-memory sink, checked against the shared contract ----

#[derive(Default)]
pub(crate) struct MemorySink {
    views: StdMutex<HashMap<String, MemView>>,
    down: AtomicBool,
    /// Calls that reached a view, and the changes they carried.
    calls: StdMutex<HashMap<String, (usize, usize)>>,
    /// The parts of snapshots that reached a view, and the most rows in one.
    parts: StdMutex<HashMap<String, (usize, usize)>>,
}

struct MemView {
    columns: Vec<Column>,
    rows: Vec<Vec<Value>>,
    position: u64,
}

impl MemorySink {
    pub(crate) fn rows(&self, view: &str) -> Vec<Vec<Value>> {
        let mut rows = self.views.lock().unwrap()[view].rows.clone();
        rows.sort_by_key(|r| format!("{r:?}"));
        rows
    }

    /// How many calls a view got, and how many changes they carried.
    fn calls(&self, view: &str) -> (usize, usize) {
        self.calls
            .lock()
            .unwrap()
            .get(view)
            .copied()
            .unwrap_or_default()
    }

    fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }
}

#[async_trait]
impl Sink for MemorySink {
    async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
        schema.validate()?;
        let mut views = self.views.lock().unwrap();
        match views.get_mut(&schema.name) {
            Some(view) if !schema.columns.starts_with(&view.columns) => Err(SinkError::Layout(
                format!("{} has other columns", schema.name),
            )),
            Some(view) => {
                view.columns = schema.columns.clone();
                for row in &mut view.rows {
                    row.resize(schema.columns.len(), Value::Null);
                }
                Ok(())
            }
            None => {
                let view = MemView {
                    columns: schema.columns.clone(),
                    rows: vec![],
                    position: 0,
                };
                views.insert(schema.name.clone(), view);
                Ok(())
            }
        }
    }

    async fn position(&self, view: &str) -> Result<u64, SinkError> {
        Ok(self
            .views
            .lock()
            .unwrap()
            .get(view)
            .map_or(0, |v| v.position))
    }

    async fn apply(
        &self,
        schema: &ViewSchema,
        batch: u64,
        changes: &[Change],
    ) -> Result<(), SinkError> {
        self.write(schema, Some(batch), changes)
    }

    async fn apply_part(&self, schema: &ViewSchema, changes: &[Change]) -> Result<(), SinkError> {
        {
            let mut parts = self.parts.lock().unwrap();
            let entry = parts.entry(schema.name.clone()).or_default();
            entry.0 += 1;
            entry.1 = entry.1.max(changes.len());
        }
        self.write(schema, None, changes)
    }
}

impl MemorySink {
    fn write(
        &self,
        schema: &ViewSchema,
        batch: Option<u64>,
        changes: &[Change],
    ) -> Result<(), SinkError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(SinkError::Backend("down".into()));
        }
        if batch.is_some() {
            let mut calls = self.calls.lock().unwrap();
            let entry = calls.entry(schema.name.clone()).or_default();
            entry.0 += 1;
            entry.1 += changes.len();
        }
        let plan = plan(schema, changes)?;
        let mut views = self.views.lock().unwrap();
        let view = views.get_mut(&schema.name).expect("prepared");
        if batch.is_some_and(|b| b <= view.position) {
            return Ok(());
        }
        let key: Vec<usize> = schema
            .key
            .iter()
            .map(|k| schema.columns.iter().position(|c| &c.name == k).unwrap())
            .collect();
        let same =
            |row: &[Value], wanted: &[Value]| key.iter().zip(wanted).all(|(&i, w)| &row[i] == w);
        view.rows
            .retain(|row| !plan.deletes.iter().any(|k| same(row, k)));
        view.rows.extend(plan.inserts);
        if let Some(batch) = batch {
            view.position = batch;
        }
        Ok(())
    }

    /// How many parts of snapshots a view got, and the most rows in one.
    fn parts(&self, view: &str) -> (usize, usize) {
        self.parts
            .lock()
            .unwrap()
            .get(view)
            .copied()
            .unwrap_or_default()
    }
}

#[async_trait]
impl Inspect for MemorySink {
    async fn rows(&self, schema: &ViewSchema) -> Vec<Vec<Value>> {
        self.views.lock().unwrap()[&schema.name].rows.clone()
    }
}

mod memory_sink_contract {
    use super::*;
    c2s_core::sink_contract_tests!(|| async { Some(MemorySink::default()) });
}

// ---- the config and documents the tests use ----

const FIELDS: &str = r#"
    fields:
      - {name: id, expr: "doc->>'_id'", type: text}
      - {name: owner_id, expr: "doc->'data'->>'owner_id'", type: text}
      - {name: label, expr: "doc->'data'->'meta'->>'label'", type: text}
      - {name: created, expr: "doc->'data'->'meta'->>'created'", type: timestamp}
"#;

const ITEMS: &str = r#"
  - {name: items, from: item, fields: [id, label, created], key: [id], sinks: [a]}"#;
const BY_MONTH: &str = r#"
  - name: by_month
    from: item
    sinks: [a, b]
    group_by:
      - {name: month, expr: "strftime('%Y-%m', created)"}
    aggregates:
      - {name: count_alpha, count: owner_id, where: "label = 'alpha'"}
      - {name: count_beta, count: owner_id, where: "label = 'beta'"}"#;
const BY_PLACE: &str = r#"
  - name: by_place
    from: item
    sinks: [a]
    group_by:
      - {name: place, expr: label}
    aggregates:
      - {name: total, sum: "CAST(strftime('%m', created) AS INTEGER)"}
      - {name: items, count: id}"#;

// These keep state of their own besides the totals, see `aggregate`.
const BY_LABEL: &str = r#"
  - name: stats
    from: item
    sinks: [a]
    group_by:
      - {name: label, expr: label}
    aggregates:
      - {name: first_created, min: created, type: timestamp}
      - {name: last_created, max: created, type: timestamp}
      - {name: months, count_distinct: "strftime('%Y-%m', created)"}
      - {name: avg_day, avg: "CAST(strftime('%d', created) AS INTEGER)"}
      - {name: total, count: id}
      - {name: late, count: id, where: "created >= '2026-02-01'"}"#;

fn yaml(state: &str, views: &[&str]) -> String {
    format!(
        "state: {state:?}
feeds:
  - id: item
    selector: '{{\"selector\": {{\"type\": \"item\"}}}}'
{FIELDS}
sinks:
  - {{id: a, type: sqlite, path: a.db}}
  - {{id: b, type: sqlite, path: b.db}}
views:{}",
        views.concat()
    )
}

fn config(state: &str, views: &[&str]) -> Config {
    Config::parse(&yaml(state, views)).unwrap()
}

#[derive(Clone)]
enum Op {
    Put(&'static str, Option<&'static str>, Option<&'static str>),
    PutOwner(
        &'static str,
        Option<&'static str>,
        Option<&'static str>,
        &'static str,
    ),
    Delete(&'static str),
}
use Op::{Delete, Put, PutOwner};

const ALPHA: Option<&str> = Some("alpha");
const BETA: Option<&str> = Some("beta");
const JAN: Option<&str> = Some("2026-01-10");
const FEB: Option<&str> = Some("2026-02-10");

type Model = BTreeMap<&'static str, (Option<&'static str>, Option<&'static str>)>;

struct Harness {
    engine: Arc<Engine>,
    a: Arc<MemorySink>,
    b: Arc<MemorySink>,
    batches: u64,
    revs: u64,
}

impl Harness {
    async fn new(views: &[&str]) -> Self {
        Self::with(Engine::open(config(":memory:", views)).await.unwrap()).await
    }

    async fn new_with_rows(views: &[&str], max_rows: usize) -> Self {
        let engine = Engine::open(config(":memory:", views)).await.unwrap();
        Self::with(engine.with_max_rows(max_rows)).await
    }

    async fn with(engine: Engine) -> Self {
        let engine =
            Arc::new(engine.with_retry(Duration::from_millis(5), Duration::from_millis(20)));
        let a = Arc::new(MemorySink::default());
        let b = Arc::new(MemorySink::default());
        engine.prepare_sink("a", &*a).await.unwrap();
        engine.prepare_sink("b", &*b).await.unwrap();
        let batches = engine.batch().await.unwrap();
        Harness {
            engine,
            a,
            b,
            batches,
            revs: 0,
        }
    }

    fn changes(&mut self, ops: &[Op]) -> Vec<DocChange> {
        ops.iter()
            .map(|op| {
                self.revs += 1;
                let rev = format!("{}-x", self.revs);
                let (id, owner, place, date, deleted) = match op {
                    Put(id, place, date) => (*id, format!("p-{id}"), *place, *date, false),
                    PutOwner(id, place, date, owner) => {
                        (*id, owner.to_string(), *place, *date, false)
                    }
                    Delete(id) => (*id, String::new(), None, None, true),
                };
                let doc = if deleted {
                    json!({"_id": id, "_rev": rev, "_deleted": true})
                } else {
                    json!({"_id": id, "_rev": rev, "data": {
                        "owner_id": owner,
                        "meta": {"label": place, "created": date}}})
                };
                DocChange {
                    id: id.into(),
                    rev,
                    deleted,
                    doc,
                }
            })
            .collect()
    }

    async fn try_push(&mut self, ops: &[Op]) -> Result<u64, EngineError> {
        let changes = self.changes(ops);
        self.batches += 1;
        let batch = Batch {
            seq: format!("{}-s", self.batches),
            changes,
        };
        self.engine.apply_batch("item", &batch).await
    }

    async fn push(&mut self, ops: &[Op]) {
        self.try_push(ops).await.unwrap();
    }

    async fn deliver(&self) {
        self.engine.deliver("a", &*self.a).await.unwrap();
        self.engine.deliver("b", &*self.b).await.unwrap();
    }

    async fn run(&mut self, ops: &[Op]) {
        self.push(ops).await;
        self.deliver().await;
    }
}

pub(crate) fn sorted(mut rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    rows.sort_by_key(|r| format!("{r:?}"));
    rows
}

fn text(s: Option<&str>) -> Value {
    s.map_or(Null, |s| Text(s.into()))
}

fn timestamp(s: Option<&str>) -> Value {
    s.map_or(Null, |s| Text(format!("{s} 00:00:00")))
}

fn expected_items(model: &Model, normalized: bool) -> Vec<Vec<Value>> {
    let rows = model
        .iter()
        .map(|(id, (place, date))| {
            vec![
                text(Some(id)),
                text(*place),
                if normalized {
                    timestamp(*date)
                } else {
                    text(*date)
                },
            ]
        })
        .collect();
    sorted(rows)
}

fn expected_months(model: &Model) -> Vec<Vec<Value>> {
    let mut months: BTreeMap<Option<String>, (i64, i64)> = BTreeMap::new();
    for (place, date) in model.values() {
        let totals = months.entry(date.map(|d| d[..7].to_string())).or_default();
        totals.0 += i64::from(*place == ALPHA);
        totals.1 += i64::from(*place == BETA);
    }
    let rows = months
        .into_iter()
        .map(|(month, (alpha, beta))| vec![month.map_or(Null, Text), Integer(alpha), Integer(beta)])
        .collect();
    sorted(rows)
}

fn expected_places(model: &Model) -> Vec<Vec<Value>> {
    let mut places: BTreeMap<Option<&str>, (f64, i64)> = BTreeMap::new();
    for (place, date) in model.values() {
        let totals = places.entry(*place).or_default();
        totals.0 += date.map_or(0.0, |d| d[5..7].parse::<f64>().unwrap());
        totals.1 += 1;
    }
    let rows = places
        .into_iter()
        .map(|(place, (total, items))| vec![text(place), Real(total), Integer(items)])
        .collect();
    sorted(rows)
}

fn expected_stats(model: &Model, normalized: bool) -> Vec<Vec<Value>> {
    #[derive(Default)]
    struct Group<'a> {
        dates: Vec<&'a str>,
        total: i64,
        late: i64,
    }
    let mut groups: BTreeMap<Option<&str>, Group> = BTreeMap::new();
    for (label, date) in model.values() {
        let group = groups.entry(*label).or_default();
        group.total += 1;
        if let Some(date) = date {
            group.dates.push(date);
            group.late += i64::from(*date >= "2026-02-01");
        }
    }
    let when = |date: Option<&&str>| match (date, normalized) {
        (None, _) => Null,
        (Some(d), true) => Text(format!("{d} 00:00:00")),
        (Some(d), false) => Text(d.to_string()),
    };
    let rows = groups
        .into_iter()
        .map(|(label, group)| {
            let months: std::collections::BTreeSet<_> =
                group.dates.iter().map(|d| &d[..7]).collect();
            let days: Vec<f64> = group
                .dates
                .iter()
                .map(|d| d[8..10].parse::<f64>().unwrap())
                .collect();
            let avg = match days.len() {
                0 => Null,
                n => Real(days.iter().sum::<f64>() / n as f64),
            };
            vec![
                text(label),
                when(group.dates.iter().min()),
                when(group.dates.iter().max()),
                Integer(months.len() as i64),
                avg,
                Integer(group.total),
                Integer(group.late),
            ]
        })
        .collect();
    sorted(rows)
}

fn model(entries: &[(&'static str, Option<&'static str>, Option<&'static str>)]) -> Model {
    entries
        .iter()
        .map(|(id, place, date)| (*id, (*place, *date)))
        .collect()
}

/// Checks the engine's own tables and both sinks against the model.
async fn check(h: &Harness, model: &Model, context: &str) {
    let all = [ITEMS, BY_MONTH, BY_PLACE];
    let has = |name: &str| h.engine.config().views.iter().any(|v| v.name == name);
    let _ = all;
    if has("items") {
        assert_eq!(
            sorted(h.engine.view_rows("items").await.unwrap()),
            expected_items(model, false),
            "{context}: engine items"
        );
        assert_eq!(
            h.a.rows("items"),
            expected_items(model, true),
            "{context}: sink items"
        );
    }
    if has("by_month") {
        assert_eq!(
            sorted(h.engine.view_rows("by_month").await.unwrap()),
            expected_months(model),
            "{context}: engine by_month"
        );
        assert_eq!(
            h.a.rows("by_month"),
            expected_months(model),
            "{context}: sink a by_month"
        );
        assert_eq!(
            h.b.rows("by_month"),
            expected_months(model),
            "{context}: sink b by_month"
        );
    }
    if has("stats") {
        assert_eq!(
            sorted(h.engine.view_rows("stats").await.unwrap()),
            expected_stats(model, false),
            "{context}: engine stats"
        );
        assert_eq!(
            h.a.rows("stats"),
            expected_stats(model, true),
            "{context}: sink stats"
        );
    }
    if has("by_place") {
        assert_eq!(
            sorted(h.engine.view_rows("by_place").await.unwrap()),
            expected_places(model),
            "{context}: engine by_place"
        );
        assert_eq!(
            h.a.rows("by_place"),
            expected_places(model),
            "{context}: sink by_place"
        );
    }
}

fn temp_state(name: &str) -> String {
    let dir = std::env::temp_dir().join(format!("c2s-engine-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("state.sqlite").to_string_lossy().into_owned()
}

fn clean(path: &str) {
    let _ = std::fs::remove_dir_all(std::path::Path::new(path).parent().unwrap());
}

// ---- behaviour ----

#[tokio::test]
async fn copy_view_follows_documents() {
    let mut h = Harness::new(&[ITEMS]).await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    check(
        &h,
        &model(&[("a", ALPHA, JAN), ("b", BETA, FEB)]),
        "inserted",
    )
    .await;

    h.run(&[Put("a", BETA, FEB)]).await;
    check(&h, &model(&[("a", BETA, FEB), ("b", BETA, FEB)]), "updated").await;

    h.run(&[Delete("a")]).await;
    check(&h, &model(&[("b", BETA, FEB)]), "deleted").await;
}

#[tokio::test]
async fn the_last_change_to_a_document_in_a_batch_wins() {
    let mut h = Harness::new(&[ITEMS, BY_MONTH]).await;
    h.run(&[Put("a", ALPHA, JAN), Put("a", BETA, FEB)]).await;
    check(&h, &model(&[("a", BETA, FEB)]), "two changes").await;
    h.run(&[Put("b", ALPHA, JAN), Delete("b")]).await;
    check(&h, &model(&[("a", BETA, FEB)]), "created and deleted").await;
}

#[tokio::test]
async fn aggregates_follow_documents() {
    let mut h = Harness::new(&[BY_MONTH, BY_PLACE]).await;
    h.run(&[
        Put("a", ALPHA, JAN),
        Put("b", ALPHA, JAN),
        Put("c", BETA, FEB),
    ])
    .await;
    check(
        &h,
        &model(&[("a", ALPHA, JAN), ("b", ALPHA, JAN), ("c", BETA, FEB)]),
        "counted",
    )
    .await;

    // A report moves to another group.
    h.run(&[Put("a", BETA, FEB)]).await;
    check(
        &h,
        &model(&[("a", BETA, FEB), ("b", ALPHA, JAN), ("c", BETA, FEB)]),
        "moved",
    )
    .await;

    // A group with no reports left disappears.
    h.run(&[Delete("b"), Delete("a")]).await;
    check(&h, &model(&[("c", BETA, FEB)]), "emptied").await;
}

#[tokio::test]
async fn groups_may_be_null_and_stay_while_they_have_reports() {
    let mut h = Harness::new(&[BY_MONTH, BY_PLACE]).await;
    h.run(&[Put("a", None, None)]).await;
    h.run(&[Put("b", None, None)]).await;
    check(
        &h,
        &model(&[("a", None, None), ("b", None, None)]),
        "null group",
    )
    .await;
    h.run(&[Delete("a"), Delete("b")]).await;
    check(&h, &model(&[]), "null group gone").await;
}

#[tokio::test]
async fn the_same_changes_twice_change_nothing() {
    let mut h = Harness::new(&[ITEMS, BY_MONTH, BY_PLACE]).await;
    let ops = [Put("a", ALPHA, JAN), Put("b", BETA, FEB)];
    h.run(&ops).await;
    let outbox = h.engine.outbox_len().await.unwrap();
    h.run(&ops).await;
    check(
        &h,
        &model(&[("a", ALPHA, JAN), ("b", BETA, FEB)]),
        "replayed",
    )
    .await;
    assert_eq!(
        h.engine.outbox_len().await.unwrap(),
        outbox,
        "nothing new for the sinks"
    );
}

#[tokio::test]
async fn edits_that_do_not_touch_a_view_send_it_nothing() {
    let mut h = Harness::new(&[ITEMS]).await;
    h.run(&[Put("a", ALPHA, JAN)]).await;
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    let batch = h.engine.batch().await.unwrap();
    // Only the owner changes, and the view does not have it.
    h.run(&[PutOwner("a", ALPHA, JAN, "someone-else")]).await;
    assert_eq!(h.engine.batch().await.unwrap(), batch + 1);
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    check(&h, &model(&[("a", ALPHA, JAN)]), "unchanged").await;
}

#[tokio::test]
async fn a_failed_batch_changes_nothing() {
    let broken = r#"
  - name: broken
    from: item
    sinks: [a]
    group_by:
      - {name: place, expr: label}
    aggregates:
      - {name: total, sum: "abs(-9223372036854775807 - 1)"}"#;
    // Fine on no rows, which is all that is checked at startup, and an
    // error on the first one.
    let mut h = Harness::new(&[ITEMS, broken]).await;
    let error = h.try_push(&[Put("a", ALPHA, JAN)]).await.unwrap_err();
    assert!(error.to_string().contains("overflow"), "{error}");
    assert_eq!(h.engine.batch().await.unwrap(), 0);
    assert_eq!(h.engine.seq("item").await.unwrap(), None);
    assert!(h.engine.view_rows("items").await.unwrap().is_empty());
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
}

#[tokio::test]
async fn a_sink_that_is_down_catches_up_and_the_outbox_empties() {
    let mut h = Harness::new(&[ITEMS, BY_MONTH]).await;
    h.run(&[Put("a", ALPHA, JAN)]).await;
    h.a.set_down(true);
    h.push(&[Put("b", BETA, FEB)]).await;
    h.push(&[Put("a", BETA, FEB), Delete("b")]).await;
    h.push(&[Put("c", ALPHA, JAN)]).await;
    assert!(h.engine.deliver("a", &*h.a).await.is_err());
    // Sink b was not affected.
    h.engine.deliver("b", &*h.b).await.unwrap();
    let expected = model(&[("a", BETA, FEB), ("c", ALPHA, JAN)]);
    assert_eq!(h.b.rows("by_month"), expected_months(&expected));
    assert!(h.engine.outbox_len().await.unwrap() > 0);

    h.a.set_down(false);
    h.deliver().await;
    check(&h, &expected, "caught up").await;
    assert_eq!(
        h.engine.outbox_len().await.unwrap(),
        0,
        "everything delivered, nothing kept"
    );
}

#[tokio::test]
async fn a_new_sink_starts_from_a_snapshot() {
    let state = temp_state("new-sink");
    let one_sink = r#"
  - name: by_month
    from: item
    sinks: [a]
    group_by:
      - {name: month, expr: "strftime('%Y-%m', created)"}
    aggregates:
      - {name: count_alpha, count: owner_id, where: "label = 'alpha'"}
      - {name: count_beta, count: owner_id, where: "label = 'beta'"}"#;
    let mut h = Harness::with(Engine::open(config(&state, &[one_sink])).await.unwrap()).await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    h.run(&[Put("a", BETA, FEB), Put("c", ALPHA, JAN)]).await;
    assert_eq!(
        h.engine.outbox_len().await.unwrap(),
        0,
        "sink a has everything"
    );
    drop(h.engine);

    // Sink b is added later. The changes it missed are gone.
    let engine = Engine::open(config(&state, &[BY_MONTH])).await.unwrap();
    let mut h2 = Harness {
        a: h.a,
        ..Harness::with(engine).await
    };
    h2.deliver().await;
    let expected = model(&[("a", BETA, FEB), ("b", BETA, FEB), ("c", ALPHA, JAN)]);
    check(&h2, &expected, "snapshot").await;
    h2.run(&[Put("d", ALPHA, FEB)]).await;
    check(
        &h2,
        &model(&[
            ("a", BETA, FEB),
            ("b", BETA, FEB),
            ("c", ALPHA, JAN),
            ("d", ALPHA, FEB),
        ]),
        "then changes",
    )
    .await;
    clean(&state);
}

#[tokio::test]
async fn a_sink_that_lost_its_data_gets_a_snapshot() {
    let mut h = Harness::new(&[ITEMS, BY_MONTH]).await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    h.run(&[Put("c", ALPHA, FEB)]).await;
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);

    h.a = Arc::new(MemorySink::default());
    h.engine.prepare_sink("a", &*h.a).await.unwrap();
    h.deliver().await;
    check(
        &h,
        &model(&[("a", ALPHA, JAN), ("b", BETA, FEB), ("c", ALPHA, FEB)]),
        "restored",
    )
    .await;
}

#[tokio::test]
async fn work_resumes_after_a_restart() {
    let state = temp_state("restart");
    let mut h = Harness::with(
        Engine::open(config(&state, &[ITEMS, BY_MONTH]))
            .await
            .unwrap(),
    )
    .await;
    h.run(&[Put("a", ALPHA, JAN)]).await;
    // Applied, but not yet delivered, when the process stops.
    h.push(&[Put("b", BETA, FEB), Put("a", BETA, JAN)]).await;
    let (a, b) = (h.a.clone(), h.b.clone());
    let (seq, batches) = (h.engine.seq("item").await.unwrap(), h.batches);
    drop(h);

    let engine = Engine::open(config(&state, &[ITEMS, BY_MONTH]))
        .await
        .unwrap();
    assert_eq!(engine.seq("item").await.unwrap(), seq);
    assert_eq!(engine.batch().await.unwrap(), batches);
    let mut h = Harness {
        a,
        b,
        ..Harness::with(engine).await
    };
    h.deliver().await;
    check(
        &h,
        &model(&[("a", BETA, JAN), ("b", BETA, FEB)]),
        "after restart",
    )
    .await;
    h.run(&[Put("c", ALPHA, FEB)]).await;
    check(
        &h,
        &model(&[("a", BETA, JAN), ("b", BETA, FEB), ("c", ALPHA, FEB)]),
        "and on",
    )
    .await;
    clean(&state);
}

#[tokio::test]
async fn a_view_added_later_is_filled_from_the_stored_rows() {
    let state = temp_state("late-view");
    let mut h = Harness::with(Engine::open(config(&state, &[ITEMS])).await.unwrap()).await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    h.run(&[Put("c", ALPHA, FEB), Delete("b")]).await;
    let a = h.a.clone();
    drop(h);

    let engine = Engine::open(config(&state, &[ITEMS, BY_MONTH, BY_PLACE]))
        .await
        .unwrap();
    let mut h = Harness {
        a,
        ..Harness::with(engine).await
    };
    h.engine.prepare_sink("a", &*h.a).await.unwrap();
    h.deliver().await;
    check(
        &h,
        &model(&[("a", ALPHA, JAN), ("c", ALPHA, FEB)]),
        "filled",
    )
    .await;
    h.run(&[Put("d", BETA, JAN)]).await;
    check(
        &h,
        &model(&[("a", ALPHA, JAN), ("c", ALPHA, FEB), ("d", BETA, JAN)]),
        "kept up",
    )
    .await;
    clean(&state);
}

#[tokio::test]
async fn a_changed_definition_is_refused() {
    let state = temp_state("changed");
    let mut h = Harness::with(Engine::open(config(&state, &[BY_MONTH])).await.unwrap()).await;
    h.run(&[Put("a", ALPHA, JAN)]).await;
    drop(h);

    let edited = BY_MONTH.replace("label = 'alpha'", "label = 'gamma'");
    let error = Engine::open(config(&state, &[&edited]))
        .await
        .err()
        .expect("refused");
    assert!(matches!(error, EngineError::Changed(_)), "{error}");
    assert!(error.to_string().contains("by_month"));

    // Which sinks receive a view is not part of its definition.
    let moved = BY_MONTH.replace("sinks: [a, b]", "sinks: [b]");
    Engine::open(config(&state, &[&moved])).await.unwrap();

    // A field's type cannot change under the rows stored for it.
    let other_type = yaml(&state, &[BY_MONTH]).replace("type: timestamp", "type: text");
    let error = Engine::open(Config::parse(&other_type).unwrap())
        .await
        .err()
        .expect("refused");
    assert!(error.to_string().contains("source item"), "{error}");
    clean(&state);
}

#[tokio::test]
async fn background_delivery_keeps_sinks_current_and_retries() {
    let mut h = Harness::new(&[ITEMS, BY_MONTH]).await;
    let tasks = [
        h.engine.spawn_delivery("a".into(), h.a.clone()),
        h.engine.spawn_delivery("b".into(), h.b.clone()),
    ];
    let wait_for = |sink: Arc<MemorySink>, view: &'static str, expected: Vec<Vec<Value>>| async move {
        for _ in 0..400 {
            if sink
                .views
                .lock()
                .unwrap()
                .get(view)
                .is_some_and(|v| sorted(v.rows.clone()) == expected)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{view} never reached {expected:?}");
    };

    h.push(&[Put("a", ALPHA, JAN)]).await;
    wait_for(
        h.b.clone(),
        "by_month",
        expected_months(&model(&[("a", ALPHA, JAN)])),
    )
    .await;

    h.a.set_down(true);
    h.push(&[Put("b", BETA, FEB)]).await;
    h.push(&[Put("c", ALPHA, FEB)]).await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    h.a.set_down(false);
    let expected = model(&[("a", ALPHA, JAN), ("b", BETA, FEB), ("c", ALPHA, FEB)]);
    wait_for(h.a.clone(), "items", expected_items(&expected, true)).await;
    wait_for(h.b.clone(), "by_month", expected_months(&expected)).await;
    for task in tasks {
        task.abort();
    }
}

#[tokio::test]
async fn views_without_sinks_keep_no_outbox() {
    let nobody = ITEMS.replace("sinks: [a]", "sinks: []");
    let mut h = Harness::new(&[&nobody]).await;
    h.run(&[Put("a", ALPHA, JAN)]).await;
    h.run(&[Put("a", BETA, FEB)]).await;
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    assert_eq!(
        sorted(h.engine.view_rows("items").await.unwrap()),
        expected_items(&model(&[("a", BETA, FEB)]), false)
    );
}

/// Random creates, edits and deletes, some repeated, with sinks that fall
/// behind, checked after every batch against totals computed in Rust.
#[tokio::test]
async fn views_match_a_reference_model() {
    for seed in 1..=25u64 {
        let mut state = seed;
        let mut random = move |n: usize| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 33) as usize % n
        };
        // Small caps force deliveries to join few batches, large ones many.
        let mut h = Harness::new_with_rows(
            &[ITEMS, BY_MONTH, BY_PLACE, BY_LABEL],
            [1, 3, 10, 10_000][seed as usize % 4],
        )
        .await;
        let mut model = Model::new();
        let mut last: Vec<Op> = vec![];

        for step in 0..20 {
            let ops = if step > 0 && random(6) == 0 {
                last.clone() // the same changes delivered again
            } else {
                let mut ops = vec![];
                for _ in 0..1 + random(5) {
                    let id = ["a", "b", "c", "d", "e", "f"][random(6)];
                    if random(4) == 0 {
                        ops.push(Delete(id));
                    } else {
                        ops.push(Put(
                            id,
                            [ALPHA, BETA, None][random(3)],
                            [JAN, FEB, None][random(3)],
                        ));
                    }
                }
                ops
            };
            for op in &ops {
                match op {
                    Delete(id) => {
                        model.remove(id);
                    }
                    Put(id, place, date) | PutOwner(id, place, date, _) => {
                        model.insert(id, (*place, *date));
                    }
                }
            }
            h.push(&ops).await;
            last = ops;

            // Sink a is sometimes left behind for a few batches.
            if step % 3 == 0 || step == 19 {
                h.deliver().await;
                check(&h, &model, &format!("seed {seed} step {step}")).await;
            } else {
                h.engine.deliver("b", &*h.b).await.unwrap();
                assert_eq!(
                    sorted(h.engine.view_rows("by_month").await.unwrap()),
                    expected_months(&model),
                    "seed {seed} step {step}: engine"
                );
                assert_eq!(
                    h.b.rows("by_month"),
                    expected_months(&model),
                    "seed {seed} step {step}: sink b"
                );
            }
        }
    }
}

/// A real sink, through to its file.
#[tokio::test]
async fn rows_reach_a_sqlite_file_with_their_types() {
    let state = temp_state("sqlite-sink");
    let out = std::path::Path::new(&state).with_file_name("out.sqlite");
    let sink = c2s_sink_sqlite::SqliteSink::open(&out).await.unwrap();
    let mut h = Harness::with(
        Engine::open(config(&state, &[ITEMS, BY_PLACE]))
            .await
            .unwrap(),
    )
    .await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", ALPHA, FEB)]).await;
    h.run(&[Delete("a")]).await;
    h.engine.prepare_sink("a", &sink).await.unwrap();
    h.engine.deliver("a", &sink).await.unwrap();

    let conn = libsql::Builder::new_local(&out)
        .build()
        .await
        .unwrap()
        .connect()
        .unwrap();
    let mut rows = conn
        .query(
            "SELECT place, total, items, typeof(total), typeof(items) FROM by_place",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "alpha");
    assert_eq!(row.get::<f64>(1).unwrap(), 2.0);
    assert_eq!(row.get::<i64>(2).unwrap(), 1);
    assert_eq!(
        (row.get::<String>(3).unwrap(), row.get::<String>(4).unwrap()),
        ("real".into(), "integer".into())
    );
    let mut rows = conn
        .query("SELECT id, created FROM items", ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "b");
    assert_eq!(row.get::<String>(1).unwrap(), "2026-02-10 00:00:00");
    assert!(rows.next().await.unwrap().is_none());
    clean(&state);
}

// ---- config ----

#[test]
fn config_defaults() {
    let config = config(":memory:", &[ITEMS, BY_MONTH, BY_PLACE]);
    assert_eq!(config.views.len(), 3);
    let by_place = &config.views[2];
    let feed = config.source("item").unwrap();
    let types: Vec<ColumnType> = by_place.schema(feed).columns.iter().map(|c| c.ty).collect();
    assert_eq!(
        types,
        [ColumnType::Text, ColumnType::Real, ColumnType::Integer]
    );

    // A view without `sinks` goes to every sink.
    let everywhere = ITEMS.replace(", sinks: [a]", "");
    assert_eq!(
        self::config(":memory:", &[&everywhere]).views[0].sinks,
        ["a", "b"]
    );
    assert_eq!(
        Config::parse(&yaml(":memory:", &[ITEMS]).replace("state: \":memory:\"\n", ""))
            .unwrap()
            .state,
        "c2s-state.sqlite"
    );
}

#[test]
fn config_rejects_mistakes() {
    let bad = |views: &[&str]| Config::parse(&yaml(":memory:", views));
    assert!(bad(&[ITEMS]).is_ok());
    for (what, view) in [
        ("unknown feed", ITEMS.replace("from: item", "from: nope")),
        ("unknown sink", ITEMS.replace("sinks: [a]", "sinks: [nope]")),
        ("unknown field", ITEMS.replace("[id, label", "[id, nope")),
        ("no key", ITEMS.replace("key: [id], ", "")),
        (
            "key outside columns",
            ITEMS.replace("key: [id]", "key: [owner_id]"),
        ),
        (
            "unknown function",
            BY_MONTH.replace(
                "count: owner_id, where: \"label = 'alpha'\"",
                "max: owner_id",
            ),
        ),
        (
            "both functions",
            BY_MONTH.replace(
                "{name: count_alpha, count: owner_id,",
                "{name: count_alpha, count: id, sum: id,",
            ),
        ),
        (
            "bad type",
            BY_PLACE.replace(
                "{name: place, expr: label}",
                "{name: place, expr: label, type: varchar}",
            ),
        ),
        (
            "text total",
            BY_PLACE.replace(
                "{name: items, count: id}",
                "{name: items, count: id, type: text}",
            ),
        ),
        (
            "reserved name",
            ITEMS.replace("name: items", "name: _items"),
        ),
        (
            "odd characters",
            ITEMS.replace("name: items", "name: \"a b\""),
        ),
        (
            "unknown setting",
            ITEMS.replace("key: [id]", "key: [id], colour: red"),
        ),
    ] {
        assert!(bad(&[&view]).is_err(), "{what}");
    }
    assert!(bad(&[ITEMS, ITEMS]).is_err(), "duplicate view");
    assert!(Config::parse(
        &yaml(":memory:", &[]).replace("type: sqlite, path: a.db", "type: sqlite")
    )
    .is_err());
    assert!(Config::parse(
        &yaml(":memory:", &[]).replace("type: sqlite, path: a.db", "type: postgres, path: x")
    )
    .is_err());
    assert!(Config::parse(
        &yaml(":memory:", &[]).replace("type: sqlite, path: a.db", "type: oracle")
    )
    .is_err());
    let postgres = yaml(":memory:", &[]).replace(
        "type: sqlite, path: a.db",
        "type: postgres, url_env: PG_URL, schema: c2s",
    );
    match &Config::parse(&postgres).unwrap().sinks[0].kind {
        SinkKind::Postgres { connection, schema } => {
            assert_eq!(schema, "c2s");
            assert_eq!(connection.endpoint.url, SecretRef::Env("PG_URL".into()));
        }
        other => panic!("{other:?}"),
    }
    let on_sqlite = yaml(":memory:", &[]).replace("path: a.db", "path: a.db, ca_file: ca.pem");
    assert!(Config::parse(&on_sqlite).is_err());
}

#[test]
fn a_mysql_sink_takes_an_address_and_not_a_schema() {
    let mysql = |keys: &str| {
        Config::parse(
            &yaml(":memory:", &[])
                .replace("type: sqlite, path: a.db", &format!("type: mysql, {keys}")),
        )
    };
    match &mysql("url_env: MY_URL, ca_file: ca.pem").unwrap().sinks[0].kind {
        SinkKind::MySql { connection } => {
            assert_eq!(connection.endpoint.url, SecretRef::Env("MY_URL".into()));
            assert_eq!(connection.tls.ca_file.as_deref(), Some("ca.pem"));
        }
        other => panic!("{other:?}"),
    }
    assert!(mysql("path: x.db, url_env: MY_URL").is_err());
    assert!(mysql("schema: s, url_env: MY_URL").is_err());
    assert!(mysql("").is_err(), "an address is needed");
    // The driver reads certificates and keys as PKCS#12, which the config cannot name.
    assert!(mysql("url_env: MY_URL, client_cert_file: c.pem, client_key_file: k.pem").is_err());
}

/// Every example in `examples/` is a config that is accepted.
#[tokio::test]
async fn every_example_config_is_valid() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples");
    let mut found = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "yml") {
            let text = std::fs::read_to_string(&path).unwrap();
            let config =
                Config::parse(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            // The views also have to run, which opening the state checks.
            let text = text.replace("state: c2s-state.sqlite", "state: \":memory:\"");
            if let Err(error) = Engine::open(Config::parse(&text).unwrap()).await {
                panic!("{}: {error}", path.display());
            }
            assert!(!config.views.is_empty());
            found += 1;
        }
    }
    assert!(found >= 8, "{found}");
}

#[test]
fn the_example_config_is_valid() {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../examples/full.yml"
    ))
    .unwrap();
    let config = Config::parse(&text).unwrap();
    assert_eq!(config.sinks.len(), 2);
    assert_eq!(config.views.len(), 4);
    assert_eq!(config.sources.len(), 3);

    // The commented-out second feed works once it is switched on, with the
    // join also matching on `feed`.
    let on = text
        .replace("on: { owner_id: id }", "on: { owner_id: id, feed: feed }")
        .replace(
            "    fields: [id, label, owner__name]\n    key: [id]",
            "    fields: [id, label, owner__name]\n    key: [feed, id]",
        )
        .replace("  # - id: secondary", "  - id: secondary")
        .replace(
            "  #   url_env: SECONDARY_CONN_STR",
            "    url_env: SECONDARY_CONN_STR",
        )
        .replace("  #   like: primary", "    like: primary")
        .replace(
            "    key: [id]\n    fields: [id, owner",
            "    key: [feed, id]\n    fields: [id, owner",
        )
        .replace(
            "    from: entry\n    key: [id]",
            "    from: entry\n    key: [feed, id]",
        );
    let config = Config::parse(&on).unwrap();
    assert_eq!(config.feeds.len(), 2);
    assert!(config.sources.iter().all(|s| s.shared()));
}

#[test]
fn selectors_also_match_deletions() {
    let config = config(":memory:", &[ITEMS]);
    let body: serde_json::Value = serde_json::from_str(&config.feeds[0].selector).unwrap();
    assert_eq!(
        body,
        json!({"selector": {"$or": [{"type": "item"}, {"_deleted": true}]}})
    );

    // Other keys of the request body are kept.
    let with_fields = yaml(":memory:", &[ITEMS]).replace(
        "'{\"selector\": {\"type\": \"item\"}}'",
        "'{\"selector\": {\"type\": \"x\"}, \"fields\": [\"_id\"]}'",
    );
    let body: serde_json::Value =
        serde_json::from_str(&Config::parse(&with_fields).unwrap().feeds[0].selector).unwrap();
    assert_eq!(body["fields"], json!(["_id"]));

    for bad in ["not json", "[]", "{}", "{\"selector\": 1}"] {
        let text = yaml(":memory:", &[ITEMS]).replace(
            "'{\"selector\": {\"type\": \"item\"}}'",
            &format!("'{bad}'"),
        );
        assert!(Config::parse(&text).is_err(), "{bad}");
    }
}

#[tokio::test]
async fn a_sink_that_fell_behind_gets_one_call_with_the_result() {
    let mut h = Harness::new(&[ITEMS, BY_MONTH]).await;
    // Ten batches that move one report around and finish with it gone, and
    // another that stays.
    h.push(&[Put("keep", ALPHA, JAN)]).await;
    for i in 0..8 {
        h.push(&[Put("gone", [ALPHA, BETA][i % 2], [JAN, FEB][i % 2])])
            .await;
    }
    h.push(&[Delete("gone")]).await;
    h.deliver().await;
    check(&h, &model(&[("keep", ALPHA, JAN)]), "caught up").await;

    assert_eq!(h.a.calls("items").0, 1, "one call for ten batches");
    assert_eq!(h.a.calls("by_month").0, 1);
    // The report that came and went costs the sink nothing.
    assert_eq!(h.a.calls("items").1, 1);
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    assert_eq!(h.a.views.lock().unwrap()["items"].position, 10);
}

#[tokio::test]
async fn the_call_size_is_capped_in_whole_batches() {
    let mut h = Harness::new_with_rows(&[ITEMS], 3).await;
    for id in ["a", "b", "c", "d", "e", "f", "g"] {
        h.push(&[Put(id, ALPHA, JAN)]).await;
    }
    h.deliver().await;
    // One row per batch, so three batches per call: 3 + 3 + 1.
    assert_eq!(h.a.calls("items"), (3, 7));
    assert_eq!(h.a.views.lock().unwrap()["items"].position, 7);
    assert_eq!(h.a.rows("items").len(), 7);

    // A batch bigger than the cap is still sent whole.
    let mut h = Harness::new_with_rows(&[ITEMS], 1).await;
    h.push(&[
        Put("a", ALPHA, JAN),
        Put("b", ALPHA, JAN),
        Put("c", ALPHA, JAN),
    ])
    .await;
    h.deliver().await;
    assert_eq!(h.a.calls("items"), (1, 3));
}

#[tokio::test]
async fn changes_that_cancel_out_still_move_the_sink_forward() {
    let mut h = Harness::new(&[ITEMS]).await;
    h.push(&[Put("a", ALPHA, JAN)]).await;
    h.push(&[Delete("a")]).await;
    h.deliver().await;
    assert_eq!(h.a.views.lock().unwrap()["items"].position, 2);
    assert!(h.a.rows("items").is_empty());
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    // And the next change is not mistaken for a gap that needs a snapshot.
    h.run(&[Put("b", BETA, FEB)]).await;
    check(&h, &model(&[("b", BETA, FEB)]), "after").await;
}

// ---- one feed, several types of documents ----

fn types_config(state: &str, extra_source: &str) -> Config {
    Config::parse(&types_yaml(state, extra_source, "")).unwrap()
}

fn types_yaml(state: &str, extra_source: &str, extra_views: &str) -> String {
    format!(
        r#"
state: {state:?}
feeds:
  - id: all
    selector: '{{"selector": {{"_id": {{"$gt": null}}}}}}'
    sources:
      - id: items
        where: "doc->>'type' = 'item'"
        fields:
          - {{name: id, expr: "doc->>'_id'", type: text}}
          - {{name: place, expr: "doc->'data'->>'place'", type: text}}
      - id: entries
        where: "doc->>'type' = 'entry'"
        fields:
          - {{name: id, expr: "doc->>'_id'", type: text}}
          - {{name: place, expr: "doc->'data'->>'place'", type: text}}
{extra_source}
sinks:
  - {{id: a, type: sqlite, path: a.db}}
  - {{id: b, type: sqlite, path: b.db}}
views:
  - {{name: item_rows, from: items, key: [id], sinks: [a]}}
  - name: entries_by_label
    from: entries
    sinks: [a, b]
    group_by:
      - {{name: place, expr: place}}
    aggregates:
      - {{name: entries, count: id}}
{extra_views}
"#
    )
}

fn typed_doc(id: &str, doc_type: &str, place: &str) -> DocChange {
    DocChange {
        id: id.into(),
        rev: "1-x".into(),
        deleted: false,
        doc: json!({"_id": id, "_rev": "1-x", "type": doc_type,
                    "data": {"place": place}}),
    }
}

fn tombstone(id: &str) -> DocChange {
    DocChange {
        id: id.into(),
        rev: "2-x".into(),
        deleted: true,
        doc: json!({"_id": id, "_rev": "2-x", "_deleted": true}),
    }
}

/// A batch read by the job that reads the feed again.
async fn backfill_batch(h: &Harness, n: u32, changes: Vec<DocChange>) {
    let batch = Batch {
        seq: format!("{n}-b"),
        changes,
    };
    h.engine.apply_backfill("all", &batch).await.unwrap();
}

async fn feed_batch(h: &Harness, n: u32, changes: Vec<DocChange>) {
    let batch = Batch {
        seq: format!("{n}-s"),
        changes,
    };
    h.engine.apply_batch("all", &batch).await.unwrap();
}

fn row(values: &[&str]) -> Vec<Value> {
    values.iter().map(|v| text(Some(v))).collect()
}

#[tokio::test]
async fn documents_go_to_the_source_their_type_matches() {
    let h = Harness::with(Engine::open(types_config(":memory:", "")).await.unwrap()).await;
    feed_batch(
        &h,
        1,
        vec![
            typed_doc("d1", "item", "alpha"),
            typed_doc("v1", "entry", "alpha"),
            typed_doc("v2", "entry", "gamma"),
            typed_doc("x1", "something_else", "alpha"),
        ],
    )
    .await;
    h.deliver().await;
    assert_eq!(h.a.rows("item_rows"), vec![row(&["d1", "alpha"])]);
    assert_eq!(
        h.a.rows("entries_by_label"),
        vec![
            vec![text(Some("alpha")), Integer(1)],
            vec![text(Some("gamma")), Integer(1)]
        ]
    );

    // A document whose type changes leaves one source and joins the other.
    feed_batch(&h, 2, vec![typed_doc("d1", "entry", "alpha")]).await;
    h.deliver().await;
    assert!(h.a.rows("item_rows").is_empty());
    assert_eq!(
        h.a.rows("entries_by_label"),
        vec![
            vec![text(Some("alpha")), Integer(2)],
            vec![text(Some("gamma")), Integer(1)]
        ]
    );

    // A deletion needs only the id. One for a document nobody stored changes nothing.
    feed_batch(&h, 3, vec![tombstone("v1"), tombstone("never-seen")]).await;
    h.deliver().await;
    assert_eq!(
        h.a.rows("entries_by_label"),
        vec![
            vec![text(Some("alpha")), Integer(1)],
            vec![text(Some("gamma")), Integer(1)]
        ]
    );
    assert_eq!(h.b.rows("entries_by_label"), h.a.rows("entries_by_label"));
    assert_eq!(h.engine.seq("all").await.unwrap().as_deref(), Some("3-s"));
}

#[tokio::test]
async fn a_batch_nobody_wants_changes_nothing() {
    let h = Harness::with(Engine::open(types_config(":memory:", "")).await.unwrap()).await;
    feed_batch(&h, 1, vec![typed_doc("x1", "something_else", "alpha")]).await;
    h.deliver().await;
    assert!(h.engine.view_rows("item_rows").await.unwrap().is_empty());
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
}

const EXTRAS: &str = r#"      - id: extras
        where: "doc->>'type' = 'extra'"
        fields:
          - {name: id, expr: "doc->>'_id'", type: text}
          - {name: place, expr: "doc->'data'->>'place'", type: text}"#;

/// How many changes a view has had queued for its sinks since a batch.
async fn outbox_after(h: &Harness, view: &str, batch: i64) -> i64 {
    let mut rows = h
        .engine
        .conn
        .query(
            "SELECT COUNT(*) FROM outbox WHERE view = ?1 AND batch > ?2",
            params![view.to_string(), batch],
        )
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().get(0).unwrap()
}

fn doc_with(id: &str, doc_type: &str, data: serde_json::Value) -> DocChange {
    DocChange {
        id: id.into(),
        rev: "1-x".into(),
        deleted: false,
        doc: json!({"_id": id, "_rev": "1-x", "type": doc_type, "data": data}),
    }
}

#[tokio::test]
async fn a_source_added_to_a_feed_already_read_is_filled_by_reading_it_again() {
    let state = temp_state("late-source");
    let h = Harness::with(Engine::open(types_config(&state, "")).await.unwrap()).await;
    let docs = vec![
        typed_doc("d1", "item", "alpha"),
        typed_doc("d2", "entry", "beta"),
        typed_doc("d3", "extra", "gamma"),
        typed_doc("d4", "extra", "delta"),
    ];
    feed_batch(&h, 1, docs.clone()).await;
    h.deliver().await;
    drop(h);

    let views = "  - {name: extra_rows, from: extras, key: [id], sinks: [a]}";
    let config = Config::parse(&types_yaml(&state, EXTRAS, views)).unwrap();
    let engine = Engine::open(config).await.unwrap();
    // The documents of the new source were not kept, so they are read again
    // next to the reader that follows the feed, which stays where it was.
    assert_eq!(engine.backfill("all").await.unwrap().as_deref(), Some("0"));
    assert_eq!(engine.seq("all").await.unwrap().as_deref(), Some("1-s"));
    let h = Harness::with(engine).await;
    backfill_batch(&h, 2, docs).await;
    h.deliver().await;

    assert_eq!(
        h.a.rows("extra_rows"),
        vec![row(&["d3", "gamma"]), row(&["d4", "delta"])]
    );
    // What was already there did not change, so nothing was sent for it.
    assert_eq!(outbox_after(&h, "item_rows", 1).await, 0);
    assert_eq!(outbox_after(&h, "entries_by_label", 1).await, 0);
    assert_eq!(h.a.rows("item_rows"), vec![row(&["d1", "alpha"])]);
    clean(&state);
}

/// A field added to a source, and an expression and a condition changed, are
/// made good by reading the feed again. Views follow by the difference.
#[tokio::test]
async fn a_changed_source_is_corrected_by_reading_it_again() {
    let state = temp_state("changed-source");
    let docs = vec![
        doc_with(
            "d1",
            "item",
            json!({"place": "alpha", "alt": "north", "size": 3}),
        ),
        doc_with(
            "d2",
            "item",
            json!({"place": "beta", "alt": "south", "size": 4}),
        ),
        doc_with(
            "d3",
            "item",
            json!({"place": "alpha", "alt": "south", "size": 5}),
        ),
    ];
    let h = Harness::with(Engine::open(types_config(&state, "")).await.unwrap()).await;
    feed_batch(&h, 1, docs.clone()).await;
    h.deliver().await;
    assert_eq!(h.a.rows("item_rows").len(), 3);
    drop(h);

    // A new field, read from the documents again, and a view over it. The
    // old view lists its fields, so that it stays as it was.
    let sizes = r#"  - name: sizes
    from: items
    sinks: [a]
    group_by:
      - {name: place, expr: place}
    aggregates:
      - {name: total, sum: size}"#;
    let items_end = "type: text}\n      - id: entries";
    let with_size_field = "type: text}\n          - {name: size, expr: \"doc->'data'->>'size'\", type: integer}\n      - id: entries";
    let with_size = types_yaml(&state, "", sizes)
        .replace(
            "{name: item_rows, from: items, key: [id], sinks: [a]}",
            "{name: item_rows, from: items, key: [id], fields: [id, place], sinks: [a]}",
        )
        .replacen(items_end, with_size_field, 1);
    let engine = Engine::open(Config::parse(&with_size).unwrap())
        .await
        .unwrap();
    assert_eq!(engine.backfill("all").await.unwrap().as_deref(), Some("0"));
    let h = Harness::with(engine).await;
    backfill_batch(&h, 2, docs.clone()).await;
    h.deliver().await;
    assert_eq!(
        sorted(h.engine.view_rows("sizes").await.unwrap()),
        vec![
            vec![text(Some("alpha")), Real(8.0)],
            vec![text(Some("beta")), Real(4.0)]
        ]
    );
    assert_eq!(
        h.a.rows("sizes"),
        sorted(h.engine.view_rows("sizes").await.unwrap())
    );
    assert_eq!(outbox_after(&h, "item_rows", 1).await, 0);
    drop(h);

    // The place now comes from another part of the document: rows and totals follow.
    let moved = with_size.replace("doc->'data'->>'place'", "doc->'data'->>'alt'");
    let engine = Engine::open(Config::parse(&moved).unwrap()).await.unwrap();
    assert_eq!(engine.backfill("all").await.unwrap().as_deref(), Some("0"));
    let h = Harness::with(engine).await;
    backfill_batch(&h, 3, docs.clone()).await;
    h.deliver().await;
    assert_eq!(
        h.a.rows("item_rows"),
        vec![
            row(&["d1", "north"]),
            row(&["d2", "south"]),
            row(&["d3", "south"])
        ]
    );
    assert_eq!(
        h.a.rows("sizes"),
        vec![
            vec![text(Some("north")), Real(3.0)],
            vec![text(Some("south")), Real(9.0)]
        ]
    );
    drop(h);

    // A narrower condition drops the rows that no longer match.
    let narrower = moved.replace(
        "where: \"doc->>'type' = 'item'\"",
        "where: \"doc->>'type' = 'item' AND doc->'data'->>'size' > 3\"",
    );
    let engine = Engine::open(Config::parse(&narrower).unwrap())
        .await
        .unwrap();
    let h = Harness::with(engine).await;
    backfill_batch(&h, 4, docs).await;
    h.deliver().await;
    assert_eq!(
        h.a.rows("item_rows"),
        vec![row(&["d2", "south"]), row(&["d3", "south"])]
    );
    assert_eq!(
        h.a.rows("sizes"),
        vec![vec![text(Some("south")), Real(9.0)]]
    );
    clean(&state);
}

#[tokio::test]
async fn views_stored_with_their_source_fields_are_still_accepted() {
    let state = temp_state("legacy-view");
    let engine = Engine::open(types_config(&state, "")).await.unwrap();
    // How an older version stored a definition: with the source's fields in it.
    let key = "def:view:item_rows";
    let current = engine.meta(key).await.unwrap().unwrap();
    let mut legacy: serde_json::Value = serde_json::from_str(&current).unwrap();
    legacy["feed"] = json!("{\"fields\":[]}");
    engine.set_meta(key, &legacy.to_string()).await.unwrap();
    drop(engine);

    let engine = Engine::open(types_config(&state, "")).await.unwrap();
    assert_eq!(engine.meta(key).await.unwrap().unwrap(), current);
    clean(&state);
}

#[tokio::test]
async fn a_feed_can_be_made_to_start_over() {
    let h = Harness::with(Engine::open(types_config(":memory:", "")).await.unwrap()).await;
    feed_batch(&h, 1, vec![typed_doc("d1", "item", "alpha")]).await;
    assert_eq!(h.engine.backfill("all").await.unwrap(), None);
    assert!(h.engine.reprocess("all").await.unwrap());
    // It is read again as a job of its own. The reader that follows the feed
    // stays where it was.
    assert_eq!(
        h.engine.backfill("all").await.unwrap().as_deref(),
        Some("0")
    );
    assert_eq!(h.engine.seq("all").await.unwrap().as_deref(), Some("1-s"));
    assert!(h.engine.reprocess("nope").await.is_err());
    // Reading it again changes nothing.
    backfill_batch(&h, 2, vec![typed_doc("d1", "item", "alpha")]).await;
    h.engine.finish_backfill("all").await.unwrap();
    assert_eq!(h.engine.backfill("all").await.unwrap(), None);
    h.deliver().await;
    assert_eq!(h.a.rows("item_rows"), vec![row(&["d1", "alpha"])]);
    assert_eq!(outbox_after(&h, "item_rows", 1).await, 0);
}

/// A feed that was never read has nothing to catch up on: it reads from the start anyway.
#[tokio::test]
async fn a_feed_never_read_has_nothing_to_read_again() {
    let h = Harness::with(Engine::open(types_config(":memory:", "")).await.unwrap()).await;
    assert!(!h.engine.reprocess("all").await.unwrap());
    assert_eq!(h.engine.backfill("all").await.unwrap(), None);
}

/// A source that cannot give its history as changes starts at a position
/// and has what it holds read from the front, as a job.
#[tokio::test]
async fn a_feed_can_begin_at_a_position_with_a_job_to_read_what_is_there() {
    let h = Harness::with(Engine::open(types_config(":memory:", "")).await.unwrap()).await;
    assert!(h.engine.begin("all", "{\"at\":5}").await.unwrap());
    assert_eq!(
        h.engine.seq("all").await.unwrap().as_deref(),
        Some("{\"at\":5}")
    );
    assert_eq!(
        h.engine.backfill("all").await.unwrap().as_deref(),
        Some("0")
    );
    // The feed's own reader gets there first, and the job leaves that alone.
    feed_batch(&h, 6, vec![typed_doc("d1", "item", "new")]).await;
    backfill_batch(
        &h,
        3,
        vec![
            typed_doc("d1", "item", "old"),
            typed_doc("d2", "item", "beta"),
        ],
    )
    .await;
    h.engine.finish_backfill("all").await.unwrap();
    h.deliver().await;
    let mut rows = h.a.rows("item_rows");
    rows.sort_by_key(|r| format!("{:?}", r[0]));
    assert_eq!(rows, vec![row(&["d1", "new"]), row(&["d2", "beta"])]);
    // Once read, it carries on from where it was.
    assert!(!h.engine.begin("all", "{\"at\":9}").await.unwrap());
    assert!(h.engine.begin("nope", "x").await.is_err());
    assert_eq!(h.engine.seq("all").await.unwrap().as_deref(), Some("6-s"));
}

#[test]
fn feeds_need_fields_or_sources_and_source_names_are_unique() {
    let base = |feeds: &str| format!("feeds:\n{feeds}\nviews: []\n");
    let selector = r#"    selector: '{"selector": {}}'"#;
    let field = r#"{name: id, expr: "doc->>'_id'", type: text}"#;
    let ok = format!("  - id: f\n{selector}\n    fields: [{field}]");
    assert!(Config::parse(&base(&ok)).is_ok());
    let neither = format!("  - id: f\n{selector}");
    assert!(Config::parse(&base(&neither)).is_err());
    let both = format!("{ok}\n    sources: [{{id: s, fields: [{field}]}}]");
    assert!(Config::parse(&base(&both)).is_err());
    let empty = format!("  - id: f\n{selector}\n    sources: []");
    assert!(Config::parse(&base(&empty)).is_err());
    let twice = format!(
        "  - id: f\n{selector}\n    sources: [{{id: s, fields: [{field}]}}, {{id: s, fields: [{field}]}}]"
    );
    assert!(Config::parse(&base(&twice)).is_err());
    let across = format!(
        "  - id: f\n{selector}\n    sources: [{{id: s, fields: [{field}]}}]\n  - id: g\n{selector}\n    sources: [{{id: s, fields: [{field}]}}]"
    );
    assert!(Config::parse(&base(&across)).is_err());
}

// ---- several feeds with the same shape ----

fn shared_config(state: &str, with_second: bool, view_key: &str) -> Config {
    shared_config_named(state, with_second, view_key, "rows")
}

fn shared_config_named(state: &str, with_second: bool, view_key: &str, rows: &str) -> Config {
    let second = if with_second {
        "  - {id: secondary, like: primary, url_env: SECONDARY_URL}"
    } else {
        ""
    };
    // Only a shared source has a `feed` field to group by.
    let by_feed = if with_second {
        r#"  - name: by_feed_and_place
    from: primary
    sinks: [b]
    group_by:
      - {name: feed, expr: feed}
      - {name: place, expr: place}
    aggregates:
      - {name: total, count: id}"#
    } else {
        ""
    };
    Config::parse(&format!(
        r#"
state: {state:?}
feeds:
  - id: primary
    url_env: PRIMARY_URL
    selector: '{{"selector": {{"type": "item"}}}}'
    fields:
      - {{name: id, expr: "doc->>'_id'", type: text}}
      - {{name: place, expr: "doc->'data'->>'place'", type: text}}
{second}
sinks:
  - {{id: a, type: sqlite, path: a.db}}
  - {{id: b, type: sqlite, path: b.db}}
views:
  - {{name: {rows}, from: primary, key: {view_key}, sinks: [a]}}
  - name: by_place
    from: primary
    sinks: [a]
    group_by:
      - {{name: place, expr: place}}
    aggregates:
      - {{name: total, count: id}}
{by_feed}
"#
    ))
    .unwrap_or_else(|e| panic!("{e}"))
}

async fn batch_for(h: &Harness, feed: &str, n: u32, changes: Vec<DocChange>) {
    let batch = Batch {
        seq: format!("{n}-{feed}"),
        changes,
    };
    h.engine.apply_batch(feed, &batch).await.unwrap();
}

#[tokio::test]
async fn feeds_with_one_shape_fill_the_same_tables() {
    // The by_feed_and_place view groups by `feed`, which only a shared source has.
    let config = shared_config(":memory:", true, "[feed, id]");
    assert_eq!(config.sources.len(), 1);
    assert_eq!(config.sources[0].feeds, ["primary", "secondary"]);
    assert_eq!(config.feeds[1].selector, config.feeds[0].selector);
    assert_eq!(
        config.feeds[1].connection.endpoint.url,
        SecretRef::Env("SECONDARY_URL".into())
    );

    let h = Harness::with(Engine::open(config).await.unwrap()).await;
    // The same document id exists in both databases.
    batch_for(
        &h,
        "primary",
        1,
        vec![
            typed_doc("p1", "item", "alpha"),
            typed_doc("p2", "item", "gamma"),
        ],
    )
    .await;
    batch_for(&h, "secondary", 1, vec![typed_doc("p1", "item", "gamma")]).await;
    h.deliver().await;

    let rows = h.a.rows("rows");
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert!(rows.contains(&row(&["primary", "p1", "alpha"])));
    assert!(rows.contains(&row(&["secondary", "p1", "gamma"])));
    // Counts merge across feeds, unless the view groups by `feed`.
    assert_eq!(
        h.a.rows("by_place"),
        vec![
            vec![text(Some("alpha")), Integer(1)],
            vec![text(Some("gamma")), Integer(2)]
        ]
    );
    assert_eq!(h.b.rows("by_feed_and_place").len(), 3);

    // An edit in one feed leaves the other feed's row with the same id alone.
    batch_for(&h, "secondary", 2, vec![typed_doc("p1", "item", "alpha")]).await;
    // A deletion in one feed removes only its own row.
    batch_for(&h, "primary", 2, vec![tombstone("p2")]).await;
    h.deliver().await;
    let mut rows = h.a.rows("rows");
    rows.sort_by_key(|r| format!("{r:?}"));
    assert_eq!(
        rows,
        vec![
            row(&["primary", "p1", "alpha"]),
            row(&["secondary", "p1", "alpha"])
        ]
    );
    assert_eq!(
        h.a.rows("by_place"),
        vec![vec![text(Some("alpha")), Integer(2)]]
    );

    // Each feed has its own position.
    assert_eq!(
        h.engine.seq("primary").await.unwrap().as_deref(),
        Some("2-primary")
    );
    assert_eq!(
        h.engine.seq("secondary").await.unwrap().as_deref(),
        Some("2-secondary")
    );
}

#[tokio::test]
async fn a_second_feed_can_be_added_to_state_built_for_one() {
    let state = temp_state("second-feed");
    let h = Harness::with(
        Engine::open(shared_config(&state, false, "[id]"))
            .await
            .unwrap(),
    )
    .await;
    batch_for(
        &h,
        "primary",
        1,
        vec![
            typed_doc("p1", "item", "alpha"),
            typed_doc("p2", "item", "beta"),
        ],
    )
    .await;
    drop(h);

    // The view that had `id` for a key cannot take a feed in it, so it is
    // replaced by one that can.
    let config = shared_config_named(&state, true, "[feed, id]", "rows_by_feed");
    let engine = Engine::open(config).await.unwrap();
    // What was stored is kept and belongs to the feed that was read, which
    // needs no reading again.
    assert_eq!(
        engine.seq("primary").await.unwrap().as_deref(),
        Some("1-primary")
    );
    let h = Harness::with(engine).await;
    h.deliver().await;
    assert_eq!(
        h.a.rows("rows_by_feed"),
        vec![
            vec![text(Some("primary")), text(Some("p1")), text(Some("alpha"))],
            vec![text(Some("primary")), text(Some("p2")), text(Some("beta"))],
        ]
    );
    batch_for(&h, "secondary", 1, vec![typed_doc("p1", "item", "alpha")]).await;
    h.deliver().await;
    assert_eq!(h.a.rows("rows_by_feed").len(), 3);
    let by_place = sorted(h.engine.view_rows("by_place").await.unwrap());
    assert_eq!(
        by_place,
        vec![
            vec![text(Some("alpha")), Integer(2)],
            vec![text(Some("beta")), Integer(1)]
        ]
    );
    drop(h);

    // A shared source cannot go back to one feed, nor lose one.
    let error = Engine::open(shared_config(&state, false, "[id]"))
        .await
        .err()
        .expect("refused");
    assert!(matches!(error, EngineError::Changed(_)), "{error}");
    clean(&state);
}
#[test]
fn shared_feeds_are_checked() {
    let parse = |extra: &str, key: &str| {
        let text = yaml(":memory:", &[ITEMS])
            .replace("\nsinks:", &format!("\n{extra}\nsinks:"))
            .replace("key: [id]", &format!("key: {key}"));
        Config::parse(&text)
    };
    let like = |target: &str| format!("  - {{id: second, like: {target}}}");
    // The copy view must have `feed` in its key once the source is shared.
    assert!(parse(&like("item"), "[id]").is_err());
    let parsed = parse(&like("item"), "[feed, id]");
    assert!(parsed.is_ok(), "{:?}", parsed.err());
    // Without the second feed `feed` is not a field.
    assert!(parse("", "[feed, id]").is_err());
    assert!(parse(&like("nowhere"), "[feed, id]").is_err());
    assert!(parse(&like("second"), "[feed, id]").is_err());
    // A feed that is `like` another does not define anything itself.
    let with_selector = "  - {id: second, like: item, selector: '{}'}";
    assert!(parse(with_selector, "[feed, id]").is_err());
    // A field called `feed` clashes with the one every shared source gets.
    let text = yaml(":memory:", &[]).replace("\nsinks:", "\n  - {id: second, like: item}\nsinks:");
    let text = text.replace("name: id,", "name: feed,");
    assert!(Config::parse(&text).is_err());
}

#[test]
fn a_feed_can_read_from_mongodb() {
    let mongo = |extra: &str| {
        let text = yaml(":memory:", &[ITEMS]).replace(
            "    selector: '{\"selector\": {\"type\": \"item\"}}'",
            &format!("    type: mongodb\n    selector: '{{\"type\": \"item\"}}'{extra}"),
        );
        Config::parse(&text)
    };
    let both = "\n    database: shop\n    collection: orders";
    let feed = mongo(both).unwrap().feeds.remove(0);
    assert_eq!(
        feed.kind,
        FeedKind::Mongo {
            database: "shop".into(),
            collection: "orders".into()
        }
    );
    // The filter is kept as written. A couchdb selector gets its deletions added.
    assert_eq!(feed.selector, r#"{"type": "item"}"#);
    assert!(mongo("").is_err());
    assert!(mongo("\n    database: shop").is_err());
    assert!(mongo(&format!(
        "{both}\n    client_cert_file: c.pem\n    client_key_file: k.pem"
    ))
    .is_err());
    // The selector is a filter, so a list is not one.
    let list = yaml(":memory:", &[ITEMS]).replace(
        "    selector: '{\"selector\": {\"type\": \"item\"}}'",
        &format!("    type: mongodb{both}\n    selector: '[1]'"),
    );
    assert!(Config::parse(&list).is_err());
}

#[test]
fn a_feed_can_read_from_a_postgres_table() {
    let postgres = |extra: &str| {
        let text = yaml(":memory:", &[ITEMS]).replace(
            "    selector: '{\"selector\": {\"type\": \"item\"}}'",
            &format!("    type: postgres\n    selector: '{{\"type\": \"item\"}}'{extra}"),
        );
        Config::parse(&text)
    };
    let feed = postgres("\n    table: app.docs").unwrap().feeds.remove(0);
    // The columns are `id` and `doc` unless the feed says otherwise.
    assert_eq!(
        feed.kind,
        FeedKind::Postgres {
            table: "app.docs".into(),
            id_column: "id".into(),
            doc_column: "doc".into()
        }
    );
    let named = postgres("\n    table: docs\n    id_column: key\n    doc_column: body").unwrap();
    assert!(matches!(
        &named.feeds[0].kind,
        FeedKind::Postgres { id_column, doc_column, .. } if id_column == "key" && doc_column == "body"
    ));
    assert!(postgres("").is_err());
    assert!(postgres("\n    table: docs\n    database: d").is_err());
    assert!(postgres("\n    table: docs\n    id_column: ''").is_err());
    // A table is for a postgres feed only.
    let text =
        yaml(":memory:", &[ITEMS]).replace("  - id: item\n", "  - id: item\n    table: docs\n");
    assert!(Config::parse(&text).is_err());
}

#[test]
fn postgres_feed_ids_make_slot_names_that_fit() {
    let feed = |id: &str| {
        format!("  - {{id: {id}, type: postgres, table: docs, selector: '{{}}', fields: [{{name: id, expr: \"doc->>'_id'\", type: text}}]}}")
    };
    let parse = |feeds: &[String]| {
        Config::parse(&format!(
            "feeds:\n{}\nsinks:\n  - {{id: a, type: sqlite, path: a.db}}\nviews: []\n",
            feeds.join("\n")
        ))
    };
    assert!(parse(&[feed("orders")]).is_ok());
    // Slot names are lower case, so ids that differ only in case would share
    // one. Feed ids are unique without regard to case already.
    assert!(parse(&[feed("Orders"), feed("orders")]).is_err());
    // `c2s_` and the id have to fit in 63 characters.
    assert!(parse(&[feed(&"a".repeat(59))]).is_ok());
    let error = parse(&[feed(&"a".repeat(60))]).expect_err("refused");
    assert!(error.contains("63"), "{error}");
}

#[test]
fn couchdb_feeds_take_no_database_and_types_are_checked() {
    let text = yaml(":memory:", &[ITEMS]);
    let plain = Config::parse(&text).unwrap();
    assert_eq!(plain.feeds[0].kind, FeedKind::Couch);
    let with = |extra: &str| {
        Config::parse(&text.replace("  - id: item\n", &format!("  - id: item\n    {extra}\n")))
    };
    assert!(with("database: shop").is_err());
    assert!(with("type: couchdb").is_ok());
    assert!(with("type: redis").is_err());
}

#[test]
fn a_feed_that_is_like_another_has_the_same_type() {
    let text = yaml(":memory:", &[ITEMS]).replace(
        "\nsinks:",
        "\n  - {id: second, like: item, type: mongodb, database: d, collection: c}\nsinks:",
    );
    assert!(Config::parse(&text).is_err());
}

const D1: Option<&str> = Some("2026-01-10");
const D2: Option<&str> = Some("2026-02-01");
const D3: Option<&str> = Some("2026-03-05");

#[tokio::test]
async fn smallest_largest_and_distinct_follow_changes() {
    let mut h = Harness::new(&[BY_LABEL]).await;
    h.run(&[
        Put("a", ALPHA, D1),
        Put("b", ALPHA, D3),
        Put("c", ALPHA, D2),
    ])
    .await;
    check(
        &h,
        &model(&[("a", ALPHA, D1), ("b", ALPHA, D3), ("c", ALPHA, D2)]),
        "three",
    )
    .await;

    // The smallest is deleted: the next one takes over, which no addition could tell.
    h.run(&[Delete("a")]).await;
    check(
        &h,
        &model(&[("b", ALPHA, D3), ("c", ALPHA, D2)]),
        "smallest gone",
    )
    .await;

    // The largest moves back in time.
    h.run(&[Put("b", ALPHA, D1)]).await;
    check(
        &h,
        &model(&[("b", ALPHA, D1), ("c", ALPHA, D2)]),
        "largest moved",
    )
    .await;

    // A report moves to another group, and one has no date.
    h.run(&[Put("c", BETA, D2), Put("d", ALPHA, None)]).await;
    check(
        &h,
        &model(&[("b", ALPHA, D1), ("c", BETA, D2), ("d", ALPHA, None)]),
        "moved and undated",
    )
    .await;

    // Groups with nothing left go away; ones with only undated reports stay.
    h.run(&[Delete("b"), Delete("c")]).await;
    check(&h, &model(&[("d", ALPHA, None)]), "only undated").await;
    h.run(&[Delete("d")]).await;
    check(&h, &model(&[]), "empty").await;
}

#[tokio::test]
async fn a_view_of_tracked_values_added_later_is_filled() {
    let state = temp_state("late-stats");
    let mut h = Harness::with(Engine::open(config(&state, &[ITEMS])).await.unwrap()).await;
    h.run(&[Put("a", ALPHA, D1), Put("b", ALPHA, D3), Put("c", BETA, D2)])
        .await;
    h.run(&[Delete("a")]).await;
    let a = h.a.clone();
    drop(h);

    let engine = Engine::open(config(&state, &[ITEMS, BY_LABEL]))
        .await
        .unwrap();
    let mut h = Harness {
        a,
        ..Harness::with(engine).await
    };
    h.engine.prepare_sink("a", &*h.a).await.unwrap();
    h.deliver().await;
    check(&h, &model(&[("b", ALPHA, D3), ("c", BETA, D2)]), "filled").await;
    h.run(&[Delete("b")]).await;
    check(&h, &model(&[("c", BETA, D2)]), "kept up").await;
    clean(&state);
}

#[test]
fn aggregate_functions_are_checked() {
    let with = |aggregate: &str| {
        let view = format!(
            "\n  - name: v\n    from: item\n    group_by:\n      - {{name: g, expr: label}}\n    aggregates:\n      - {{name: x, {aggregate}}}"
        );
        Config::parse(&yaml(":memory:", &[&view]))
    };
    assert!(with("min: created, type: timestamp").is_ok());
    assert!(with("max: label, type: text").is_ok());
    assert!(with("avg: owner_id").is_ok());
    assert!(with("count_distinct: owner_id").is_ok());
    // The smallest of a column has the column's type, which has to be said.
    assert!(with("min: created").is_err());
    // One function each.
    assert!(with("min: created, max: created, type: text").is_err());
    assert!(with("count: id, avg: id").is_err());
    assert!(with("avg: id, type: text").is_err());
}

/// A real keeps every digit on its way to a sink, not the 15 that SQLite's JSON writes.
#[tokio::test]
async fn reals_reach_sinks_exactly() {
    let mut h = Harness::new(&[BY_LABEL]).await;
    h.run(&[
        Put("a", ALPHA, Some("2026-01-01")),
        Put("b", ALPHA, Some("2026-01-01")),
        Put("c", ALPHA, Some("2026-01-02")),
    ])
    .await;
    // The average day is 4/3, a repeating fraction.
    let expected = 4.0_f64 / 3.0;
    let rows = h.a.rows("stats");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][4], Real(expected), "{:?}", rows[0]);
    assert_eq!(
        h.engine.view_rows("stats").await.unwrap()[0][4],
        Real(expected)
    );
}

#[test]
fn batch_size_is_checked_and_inherited() {
    let with = |feed: &str| {
        Config::parse(
            &yaml(":memory:", &[ITEMS]).replace("  - id: item\n", &format!("  - id: item\n{feed}")),
        )
    };
    assert_eq!(with("").unwrap().feeds[0].batch_size, 1000);
    assert_eq!(
        with("    batch_size: 250\n").unwrap().feeds[0].batch_size,
        250
    );
    assert!(with("    batch_size: 0\n").is_err());
    assert!(with("    batch_size: 50001\n").is_err());
}

#[tokio::test]
async fn an_extreme_held_twice_survives_losing_one_holder() {
    let mut h = Harness::new(&[BY_LABEL]).await;
    h.run(&[
        Put("a", ALPHA, D1),
        Put("b", ALPHA, D1),
        Put("c", ALPHA, D3),
    ])
    .await;
    h.run(&[Delete("a")]).await;
    check(
        &h,
        &model(&[("b", ALPHA, D1), ("c", ALPHA, D3)]),
        "one holder left",
    )
    .await;
    // A value in the middle going away changes neither end.
    h.run(&[Put("d", ALPHA, D2)]).await;
    h.run(&[Delete("d")]).await;
    check(
        &h,
        &model(&[("b", ALPHA, D1), ("c", ALPHA, D3)]),
        "middle gone",
    )
    .await;
    // The largest moves up, then the old one is deleted.
    h.run(&[Put("c", ALPHA, Some("2026-04-01"))]).await;
    check(
        &h,
        &model(&[("b", ALPHA, D1), ("c", ALPHA, Some("2026-04-01"))]),
        "moved up",
    )
    .await;
    // A new document beats the stored largest without removing anything.
    h.run(&[Put("e", ALPHA, Some("2026-05-01"))]).await;
    check(
        &h,
        &model(&[
            ("b", ALPHA, D1),
            ("c", ALPHA, Some("2026-04-01")),
            ("e", ALPHA, Some("2026-05-01")),
        ]),
        "new largest",
    )
    .await;
    h.run(&[Delete("b"), Delete("c"), Delete("e")]).await;
    check(&h, &model(&[]), "empty").await;
}

/// `types_yaml` with a `size` field in the source, ahead of nothing else in
/// its table but in the middle of the joined or listed columns of a view.
fn sized(yaml: &str) -> String {
    let end = "type: text}\n      - id: entries";
    let with_size = "type: text}\n          - {name: size, expr: \"doc->'data'->>'size'\", type: integer}\n      - id: entries";
    assert!(yaml.contains(end));
    yaml.replacen(end, with_size, 1)
}

/// A copy view with no `fields` list takes every field of its source, so it
/// gains a column when the source gains a field.
#[tokio::test]
async fn a_copy_view_of_all_fields_gains_new_ones() {
    let state = temp_state("grown-view");
    let docs = vec![
        doc_with("d1", "item", json!({"place": "alpha", "size": 3})),
        doc_with("d2", "item", json!({"place": "beta"})),
    ];
    let h = Harness::with(Engine::open(types_config(&state, "")).await.unwrap()).await;
    feed_batch(&h, 1, docs.clone()).await;
    h.deliver().await;
    // A change still waiting for the sink when the view grows.
    h.a.set_down(true);
    let late = doc_with("d3", "item", json!({"place": "alpha", "size": 7}));
    feed_batch(&h, 2, vec![late.clone()]).await;
    let Harness { engine, a, b, .. } = h;
    drop(engine);
    a.set_down(false);

    let grown = sized(&types_yaml(&state, "", ""));
    let engine = Engine::open(Config::parse(&grown).unwrap()).await.unwrap();
    let mut h = Harness::with(engine).await;
    h.a = a;
    h.b = b;
    h.engine.prepare_sink("a", &*h.a).await.unwrap();
    h.deliver().await;
    assert_eq!(
        h.a.rows("item_rows"),
        sorted(h.engine.view_rows("item_rows").await.unwrap())
    );
    assert!(h
        .a
        .rows("item_rows")
        .iter()
        .all(|r| r.last() == Some(&Value::Null)));

    let mut all = docs;
    all.push(late);
    feed_batch(&h, 3, all).await;
    h.deliver().await;
    let rows = sorted(h.engine.view_rows("item_rows").await.unwrap());
    assert_eq!(h.a.rows("item_rows"), rows);
    let sizes: Vec<&Value> = rows.iter().filter_map(|r| r.last()).collect();
    assert_eq!(sizes, [&Integer(3), &Value::Null, &Integer(7)]);
    drop(h);

    // The order kept is the one the table was built with, not the config's.
    let again = Engine::open(Config::parse(&grown).unwrap()).await.unwrap();
    assert_eq!(sorted(again.view_rows("item_rows").await.unwrap()), rows);
    clean(&state);
}

/// Naming another field of the source in `fields` fills the column from the
/// stored rows, without reading anything again.
#[tokio::test]
async fn a_field_added_to_a_copy_view_is_filled_from_the_stored_rows() {
    let state = temp_state("wider-view");
    let base = sized(&types_yaml(&state, "", ""));
    let listed = |fields: &str| {
        let yaml = base.replace(
            "{name: item_rows, from: items, key: [id], sinks: [a]}",
            &format!("{{name: item_rows, from: items, key: [id], fields: [{fields}], sinks: [a]}}"),
        );
        Config::parse(&yaml).unwrap()
    };
    let docs = vec![
        doc_with("d1", "item", json!({"place": "alpha", "size": 3})),
        doc_with("d2", "item", json!({"place": "beta"})),
    ];
    let h = Harness::with(Engine::open(listed("id, place")).await.unwrap()).await;
    feed_batch(&h, 1, docs).await;
    h.deliver().await;
    let Harness { engine, a, b, .. } = h;
    drop(engine);

    let engine = Engine::open(listed("size, id, place")).await.unwrap();
    assert_eq!(engine.seq("all").await.unwrap().as_deref(), Some("1-s"));
    let mut h = Harness::with(engine).await;
    h.a = a;
    h.b = b;
    h.engine.prepare_sink("a", &*h.a).await.unwrap();
    // Only the row that has a size is sent: one out, one in.
    let (_, sent_before) = h.a.calls("item_rows");
    h.deliver().await;
    assert_eq!(h.a.calls("item_rows").1 - sent_before, 2);
    assert_eq!(
        h.a.rows("item_rows"),
        sorted(vec![
            vec![text(Some("d1")), text(Some("alpha")), Integer(3)],
            vec![text(Some("d2")), text(Some("beta")), Value::Null],
        ])
    );
    drop(h);

    // Taking a column away again is still refused.
    let narrower = Engine::open(listed("id, place")).await;
    assert!(matches!(narrower, Err(EngineError::Changed(_))));
    clean(&state);
}

#[test]
fn duckdb_sinks_are_checked() {
    let with = |sinks: &str| {
        let yaml = yaml("s.db", &[ITEMS]).replace("sinks:\n", &format!("sinks:\n{sinks}"));
        Config::parse(&yaml)
    };
    let one = "  - {id: d, type: duckdb, path: d.duckdb}\n";
    assert!(with(one).is_ok());
    let twice = format!("{one}  - {{id: e, type: duckdb, path: d.duckdb}}\n");
    assert!(with(&twice).unwrap_err().contains("another duckdb sink"));
    let url = "  - {id: d, type: duckdb, url_env: X}\n";
    assert!(with(url).unwrap_err().contains("takes only `path`"));
}

/// The sink named `d`, with the given keys, in an otherwise valid config.
fn sink_with(keys: &str) -> Result<Config, String> {
    let sink = format!("  - {{id: d, type: postgres, {keys}}}\n");
    Config::parse(&yaml("s.db", &[ITEMS]).replace("sinks:\n", &format!("sinks:\n{sink}")))
}

fn postgres_connection(keys: &str) -> Connection {
    match sink_with(keys).unwrap().sinks.remove(0).kind {
        SinkKind::Postgres { connection, .. } => connection,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_connection_is_named_by_variables_or_files() {
    let by_env = postgres_connection("url_env: PG_URL");
    assert_eq!(by_env.endpoint.url, SecretRef::Env("PG_URL".into()));
    assert_eq!(by_env.endpoint.password, None);
    assert_eq!(by_env.tls, TlsFiles::default());

    let kept_apart = postgres_connection(
        "url_file: /run/secrets/url, user_env: PG_USER, password_file: /run/secrets/pw, \
         ca_file: ca.pem, client_cert_file: c.pem, client_key_file: k.pem",
    );
    assert_eq!(
        kept_apart.endpoint,
        Endpoint {
            url: SecretRef::File("/run/secrets/url".into()),
            user: Some(SecretRef::Env("PG_USER".into())),
            password: Some(SecretRef::File("/run/secrets/pw".into())),
        }
    );
    assert_eq!(kept_apart.tls.ca_file.as_deref(), Some("ca.pem"));
    assert_eq!(kept_apart.tls.client_key_file.as_deref(), Some("k.pem"));
}

#[test]
fn a_connection_is_checked() {
    let refused = |keys: &str, why: &str| {
        let error = sink_with(keys).unwrap_err();
        assert!(error.contains(why), "{keys}: {error}");
    };
    refused("schema: x", "needs `url_env` or `url_file`");
    refused(
        "url_env: A, url_file: b",
        "`url_env` or `url_file`, not both",
    );
    refused(
        "url_env: A, password_env: B, password_file: c",
        "`password_env` or `password_file`",
    );
    refused(
        "url_env: A, user_env: B, user_file: c",
        "`user_env` or `user_file`",
    );
    refused("url_env: A, client_cert_file: c.pem", "go together");
    refused("url_env: A, client_key_file: k.pem", "go together");
    refused("url_env: A, path: x", "does not take `path`");
    // A key that nothing reads is not ignored.
    let sqlite = yaml("s.db", &[ITEMS]).replace("path: a.db", "path: a.db, password_file: p");
    assert!(Config::parse(&sqlite)
        .unwrap_err()
        .contains("takes only `path`"));
}

/// Two feeds, the second like the first, each given extra connection keys.
fn feeds_with(first: &str, second: &str) -> Result<Config, String> {
    // One key to a line in the first feed, which is written as a block.
    let first = first.replace(", ", "\n    ");
    Config::parse(&format!(
        r#"
feeds:
  - id: primary
    {first}
    selector: '{{"selector": {{"type": "item"}}}}'
    fields:
      - {{name: id, expr: "doc->>'_id'", type: text}}
  - {{id: secondary, like: primary, {second}}}
sinks:
  - {{id: a, type: sqlite, path: a.db}}
views:
  - {{name: rows, from: primary, key: [feed, id], sinks: [a]}}
"#
    ))
}

#[test]
fn a_feed_names_its_connection_the_same_way() {
    // Without an address, `CONN_STR` is read.
    let config = feeds_with("url_env: PRIMARY_URL", "url_env: SECONDARY_URL").unwrap();
    let url = |n: usize| config.feeds[n].connection.endpoint.url.clone();
    assert_eq!(url(0), SecretRef::Env("PRIMARY_URL".into()));
    assert_eq!(url(1), SecretRef::Env("SECONDARY_URL".into()));
    let config = feeds_with("batch_size: 5", "batch_size: 6").unwrap();
    assert_eq!(
        config.feeds[1].connection.endpoint.url,
        SecretRef::Env("CONN_STR".into())
    );

    let config = feeds_with(
        "url_file: /run/secrets/couch, password_file: /run/secrets/pw, ca_file: ca.pem",
        "url_env: SECONDARY_URL, user_env: SECONDARY_USER",
    )
    .unwrap();
    let (first, second) = (&config.feeds[0].connection, &config.feeds[1].connection);
    assert_eq!(
        first.endpoint.url,
        SecretRef::File("/run/secrets/couch".into())
    );
    assert_eq!(
        first.endpoint.password,
        Some(SecretRef::File("/run/secrets/pw".into()))
    );
    assert_eq!(first.tls.ca_file.as_deref(), Some("ca.pem"));
    assert_eq!(
        second.endpoint.user,
        Some(SecretRef::Env("SECONDARY_USER".into()))
    );

    let error = feeds_with("url_env: A, url_file: b", "url_env: B").unwrap_err();
    assert!(error.contains("not both"), "{error}");
    let error = feeds_with("url_env: A", "url_env: B, client_cert_file: c.pem").unwrap_err();
    assert!(error.contains("go together"), "{error}");
}

// ---- reading a feed again next to the reader that follows it ----

/// A document with a revision number.
fn rev_of(id: &str, doc_type: &str, place: &str, rev: u32) -> DocChange {
    let mut change = typed_doc(id, doc_type, place);
    change.rev = format!("{rev}-x");
    change.doc["_rev"] = json!(change.rev);
    change
}

fn gone(id: &str, rev: u32) -> DocChange {
    let mut change = tombstone(id);
    change.rev = format!("{rev}-x");
    change.doc["_rev"] = json!(change.rev);
    change
}

async fn started_over(state: &str) -> Harness {
    let h = Harness::with(Engine::open(types_config(state, "")).await.unwrap()).await;
    feed_batch(
        &h,
        1,
        vec![
            rev_of("d1", "item", "alpha", 1),
            rev_of("d2", "item", "beta", 1),
            rev_of("d3", "item", "gamma", 1),
            rev_of("d4", "item", "delta", 1),
        ],
    )
    .await;
    assert!(h.engine.reprocess("all").await.unwrap());
    h
}

#[tokio::test]
async fn the_feed_goes_on_while_a_job_reads_it_again() {
    let h = started_over(":memory:").await;
    // A change arrives, and is applied at once, before the job has read anything.
    feed_batch(&h, 2, vec![rev_of("d1", "item", "alpha again", 2)]).await;
    h.deliver().await;
    assert_eq!(h.a.rows("item_rows")[0], row(&["d1", "alpha again"]));
    assert_eq!(h.engine.seq("all").await.unwrap().as_deref(), Some("2-s"));
    assert_eq!(
        h.engine.backfill("all").await.unwrap().as_deref(),
        Some("0")
    );

    // The job reads on from where it was, and has its own position.
    backfill_batch(&h, 1, vec![rev_of("d2", "item", "beta", 1)]).await;
    assert_eq!(
        h.engine.backfill("all").await.unwrap().as_deref(),
        Some("1-b")
    );
    assert_eq!(h.engine.seq("all").await.unwrap().as_deref(), Some("2-s"));
}

#[tokio::test]
async fn a_job_does_not_undo_what_the_feed_applied() {
    let h = started_over(":memory:").await;
    // Changed, deleted and moved to another source, all after the job began.
    feed_batch(
        &h,
        2,
        vec![
            rev_of("d1", "item", "alpha again", 2),
            gone("d2", 2),
            rev_of("d3", "entry", "gamma", 2),
        ],
    )
    .await;
    // The job read the older versions before that happened.
    backfill_batch(
        &h,
        1,
        vec![
            rev_of("d1", "item", "alpha", 1),
            rev_of("d2", "item", "beta", 1),
            rev_of("d3", "item", "gamma", 1),
            rev_of("d4", "item", "delta", 1),
        ],
    )
    .await;
    h.deliver().await;
    assert_eq!(
        h.a.rows("item_rows"),
        vec![row(&["d1", "alpha again"]), row(&["d4", "delta"])]
    );
    assert_eq!(
        h.engine.view_rows("entries_by_label").await.unwrap().len(),
        1
    );
}

#[tokio::test]
async fn a_job_applies_what_is_newer_than_the_feed_has() {
    let h = started_over(":memory:").await;
    feed_batch(&h, 2, vec![rev_of("d1", "item", "second", 2)]).await;
    // The feed has not reached this change yet, but the job has.
    backfill_batch(&h, 1, vec![rev_of("d1", "item", "third", 3)]).await;
    h.deliver().await;
    assert_eq!(h.a.rows("item_rows")[0], row(&["d1", "third"]));
}

#[tokio::test]
async fn what_the_feed_applied_is_remembered_across_a_restart() {
    let state = temp_state("job-restart");
    let h = started_over(&state).await;
    feed_batch(&h, 2, vec![rev_of("d1", "item", "alpha again", 2)]).await;
    backfill_batch(&h, 1, vec![rev_of("d2", "item", "beta", 1)]).await;
    drop(h);

    let engine = Engine::open(types_config(&state, "")).await.unwrap();
    assert_eq!(
        engine.backfill("all").await.unwrap().as_deref(),
        Some("1-b")
    );
    let h = Harness::with(engine).await;
    backfill_batch(&h, 2, vec![rev_of("d1", "item", "alpha", 1)]).await;
    assert_eq!(
        sorted(h.engine.view_rows("item_rows").await.unwrap())[0],
        row(&["d1", "alpha again"])
    );
    clean(&state);
}

#[tokio::test]
async fn a_finished_job_leaves_nothing_behind() {
    let h = started_over(":memory:").await;
    feed_batch(&h, 2, vec![rev_of("d1", "item", "alpha again", 2)]).await;
    let remembered = || async {
        let mut rows = h
            .engine
            .conn
            .query("SELECT COUNT(*) FROM live", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    };
    assert_eq!(remembered().await, 1);
    h.engine.finish_backfill("all").await.unwrap();
    assert_eq!(h.engine.backfill("all").await.unwrap(), None);
    assert_eq!(remembered().await, 0);
    // Nothing is noted for changes that come after, and a job cannot be fed.
    feed_batch(&h, 3, vec![rev_of("d1", "item", "alpha once more", 3)]).await;
    assert_eq!(remembered().await, 0);
    let batch = Batch {
        seq: "9-b".into(),
        changes: vec![rev_of("d1", "item", "stale", 1)],
    };
    assert!(h.engine.apply_backfill("all", &batch).await.is_err());
}

/// The `size` column of the stored rows of `items`, in the order of their ids.
async fn sizes(engine: &Engine) -> Vec<libsql::Value> {
    let query = "SELECT size FROM feed_items ORDER BY _id";
    let mut rows = engine.conn.query(query, ()).await.unwrap();
    let mut out = vec![];
    while let Some(row) = rows.next().await.unwrap() {
        out.push(row.get_value(0).unwrap());
    }
    out
}

/// A field can be taken out and put back, also with another type. What was
/// in the column does not come back.
#[tokio::test]
async fn a_removed_field_can_be_added_again() {
    let state = temp_state("field-again");
    let listed = |yaml: String| {
        yaml.replace(
            "{name: item_rows, from: items, key: [id], sinks: [a]}",
            "{name: item_rows, from: items, key: [id], fields: [id, place], sinks: [a]}",
        )
    };
    let plain = listed(types_yaml(&state, "", ""));
    let with_size = listed(sized(&types_yaml(&state, "", "")));
    let open = |yaml: &str| Engine::open(Config::parse(yaml).unwrap());
    let docs = vec![doc_with("d1", "item", json!({"place": "alpha", "size": 3}))];

    let h = Harness::with(open(&plain).await.unwrap()).await;
    feed_batch(&h, 1, docs.clone()).await;
    drop(h);

    // Added, read again.
    let engine = open(&with_size).await.unwrap();
    let h = Harness::with(engine).await;
    backfill_batch(&h, 2, docs.clone()).await;
    assert_eq!(sizes(&h.engine).await, [libsql::Value::Integer(3)]);
    drop(h);

    // Removed: the column is gone, and nothing has to be read again for it.
    let engine = open(&plain).await.unwrap();
    assert!(engine
        .conn
        .query("SELECT size FROM feed_items", ())
        .await
        .is_err());
    drop(engine);

    // Added again: it starts empty, then is read.
    let engine = open(&with_size).await.unwrap();
    assert_eq!(sizes(&engine).await, [libsql::Value::Null]);
    let h = Harness::with(engine).await;
    backfill_batch(&h, 3, docs.clone()).await;
    assert_eq!(sizes(&h.engine).await, [libsql::Value::Integer(3)]);
    drop(h);

    // Removed, and added back as text: the old column does not decide its type.
    drop(open(&plain).await.unwrap());
    let as_text = with_size.replace(
        "{name: size, expr: \"doc->'data'->>'size'\", type: integer}",
        "{name: size, expr: \"doc->'data'->>'size'\", type: text}",
    );
    let h = Harness::with(open(&as_text).await.unwrap()).await;
    backfill_batch(&h, 4, docs).await;
    assert_eq!(sizes(&h.engine).await, [libsql::Value::Text("3".into())]);
    clean(&state);
}

/// A view that uses a field its source no longer has is found when the
/// config is read, not when the first change reaches it.
#[tokio::test]
async fn a_view_that_uses_a_removed_field_is_refused_at_startup() {
    let state = temp_state("in-use");
    let view = "  - name: sizes\n    from: items\n    sinks: [a]\n    group_by:\n      - {name: place, expr: place}\n    aggregates:\n      - {name: total, sum: size}";
    let listed = |yaml: String| {
        yaml.replace(
            "{name: item_rows, from: items, key: [id], sinks: [a]}",
            "{name: item_rows, from: items, key: [id], fields: [id, place], sinks: [a]}",
        )
    };
    let with = listed(sized(&types_yaml(&state, "", view)));
    let without = listed(types_yaml(&state, "", view));
    drop(Engine::open(Config::parse(&with).unwrap()).await.unwrap());

    let error = Engine::open(Config::parse(&without).unwrap()).await;
    let message = error.err().expect("refused").to_string();
    assert!(message.contains("view sizes"), "{message}");
    assert!(message.contains("no such column: size"), "{message}");
    clean(&state);
}

#[tokio::test]
async fn a_mistake_in_an_expression_is_found_at_startup() {
    let state = temp_state("typo");
    let view = "  - name: typo\n    from: items\n    sinks: [a]\n    group_by:\n      - {name: place, expr: plcae}\n    aggregates:\n      - {name: total, count: id}";
    let yaml = types_yaml(&state, "", view);
    let error = Engine::open(Config::parse(&yaml).unwrap()).await;
    let message = error.err().expect("refused").to_string();
    assert!(
        message.contains("view typo") && message.contains("plcae"),
        "{message}"
    );
    clean(&state);
}

/// A job that starts while another is running, because the config changed
/// again, reads everything: what the feed applied under the old definitions
/// is not noted any more.
#[tokio::test]
async fn a_job_started_again_reads_what_the_feed_applied_before() {
    let h = started_over(":memory:").await;
    feed_batch(&h, 2, vec![rev_of("d1", "item", "alpha again", 2)]).await;
    let remembered = || async {
        let mut rows = h
            .engine
            .conn
            .query("SELECT COUNT(*) FROM live", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
    };
    assert_eq!(remembered().await, 1);

    backfill_batch(&h, 1, vec![rev_of("d2", "item", "beta", 1)]).await;
    assert!(h.engine.reprocess("all").await.unwrap());
    assert_eq!(remembered().await, 0);
    assert_eq!(
        h.engine.backfill("all").await.unwrap().as_deref(),
        Some("0")
    );

    // Read from the start, nothing is held back.
    h.deliver().await;
    let (_, before) = h.a.calls("item_rows");
    backfill_batch(&h, 1, vec![rev_of("d1", "item", "another", 2)]).await;
    h.deliver().await;
    assert_eq!(h.a.calls("item_rows").1, before + 2);
}

/// A field can get another type in one step if no view uses it: its column
/// is made again, and the feed is read again to fill it.
#[tokio::test]
async fn a_field_can_change_type_when_no_view_uses_it() {
    let state = temp_state("retype");
    let listed = |yaml: String| {
        yaml.replace(
            "{name: item_rows, from: items, key: [id], sinks: [a]}",
            "{name: item_rows, from: items, key: [id], fields: [id, place], sinks: [a]}",
        )
    };
    let integer = listed(sized(&types_yaml(&state, "", "")));
    let text_typed = integer.replace(
        "{name: size, expr: \"doc->'data'->>'size'\", type: integer}",
        "{name: size, expr: \"doc->'data'->>'size'\", type: text}",
    );
    assert_ne!(integer, text_typed);
    let docs = vec![doc_with("d1", "item", json!({"place": "alpha", "size": 3}))];

    let h = Harness::with(
        Engine::open(Config::parse(&integer).unwrap())
            .await
            .unwrap(),
    )
    .await;
    feed_batch(&h, 1, docs.clone()).await;
    assert_eq!(sizes(&h.engine).await, [libsql::Value::Integer(3)]);
    drop(h);

    let engine = Engine::open(Config::parse(&text_typed).unwrap())
        .await
        .unwrap();
    assert_eq!(engine.backfill("all").await.unwrap().as_deref(), Some("0"));
    assert_eq!(engine.seq("all").await.unwrap().as_deref(), Some("1-s"));
    assert_eq!(sizes(&engine).await, [libsql::Value::Null]);
    let h = Harness::with(engine).await;
    backfill_batch(&h, 2, docs).await;
    assert_eq!(sizes(&h.engine).await, [libsql::Value::Text("3".into())]);
    clean(&state);
}

/// A view built over a field keeps the type the field had, so it is refused.
#[tokio::test]
async fn a_field_a_view_uses_cannot_change_type() {
    let state = temp_state("retype-used");
    let view = "  - name: sizes\n    from: items\n    sinks: [a]\n    group_by:\n      - {name: place, expr: place}\n    aggregates:\n      - {name: total, sum: size}";
    let integer = sized(&types_yaml(&state, "", view));
    let text_typed = integer.replace(
        "{name: size, expr: \"doc->'data'->>'size'\", type: integer}",
        "{name: size, expr: \"doc->'data'->>'size'\", type: text}",
    );
    assert_ne!(integer, text_typed);
    drop(
        Engine::open(Config::parse(&integer).unwrap())
            .await
            .unwrap(),
    );

    let error = Engine::open(Config::parse(&text_typed).unwrap()).await;
    let message = error.err().expect("refused").to_string();
    assert!(message.contains("size changed type"), "{message}");
    assert!(
        message.contains("view sizes") || message.contains("view item_rows"),
        "{message}"
    );
    clean(&state);
}

/// A document that was purged leaves no change to read, so a row is gone
/// when a whole read of the feed does not meet it.
#[tokio::test]
async fn rows_of_purged_documents_go_when_the_job_ends() {
    let h = started_over(":memory:").await;
    // d3 is not read, being purged. d4 is not read either, but the feed's
    // own reader changed it meanwhile, so it is there.
    feed_batch(&h, 2, vec![rev_of("d4", "item", "delta again", 2)]).await;
    backfill_batch(
        &h,
        1,
        vec![
            rev_of("d1", "item", "alpha", 1),
            rev_of("d2", "item", "beta", 1),
        ],
    )
    .await;
    h.deliver().await;
    assert_eq!(h.a.rows("item_rows").len(), 4);

    assert_eq!(h.engine.finish_backfill("all").await.unwrap(), 1);
    h.deliver().await;
    assert_eq!(
        h.a.rows("item_rows"),
        vec![
            row(&["d1", "alpha"]),
            row(&["d2", "beta"]),
            row(&["d4", "delta again"])
        ]
    );
    assert_eq!(h.engine.backfill("all").await.unwrap(), None);
    // Nothing is left to find the next time.
    h.engine.reprocess("all").await.unwrap();
    assert_eq!(h.engine.finish_backfill("all").await.unwrap(), 3);
}

/// What a job reads is not removed, also when the feed's reader has newer
/// copies of all of it.
#[tokio::test]
async fn a_job_that_reads_everything_removes_nothing() {
    let h = started_over(":memory:").await;
    backfill_batch(
        &h,
        1,
        vec![
            rev_of("d1", "item", "alpha", 1),
            rev_of("d2", "item", "beta", 1),
            rev_of("d3", "item", "gamma", 1),
            rev_of("d4", "item", "delta", 1),
        ],
    )
    .await;
    assert_eq!(h.engine.finish_backfill("all").await.unwrap(), 0);
    assert_eq!(h.engine.view_rows("item_rows").await.unwrap().len(), 4);
}

// ---- what the engine reports about itself ----

#[tokio::test]
async fn metrics_say_what_is_stored_and_what_each_sink_is_owed() {
    let mut h = Harness::new(&[ITEMS, BY_MONTH]).await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    let metrics = h.engine.metrics().await.unwrap();
    assert_eq!(metrics.sources, [("item".to_string(), 2)]);
    assert!(metrics.views.contains(&("items".to_string(), 2)));
    assert_eq!(metrics.batch, 1);
    // Both sinks have it all.
    assert!(metrics.owed.iter().all(|o| o.rows == 0 && o.batches == 0));
    assert_eq!(metrics.outbox.iter().map(|(_, n)| n).sum::<u64>(), 0);

    h.a.set_down(true);
    h.push(&[Put("c", ALPHA, JAN)]).await;
    h.push(&[Put("d", ALPHA, FEB)]).await;
    let metrics = h.engine.metrics().await.unwrap();
    let behind = |sink: &str, view: &str| {
        metrics
            .owed
            .iter()
            .find(|o| o.sink == sink && o.view == view)
            .map(|o| (o.batches, o.rows))
            .unwrap()
    };
    // Sink a has not taken the two batches, sink b has not either as yet.
    assert_eq!(behind("a", "items"), (2, 2));
    assert!(metrics.outbox.iter().any(|(v, n)| v == "items" && *n == 2));
    h.engine.deliver("b", &*h.b).await.unwrap();
    let metrics = h.engine.metrics().await.unwrap();
    assert_eq!(
        metrics
            .owed
            .iter()
            .find(|o| o.sink == "b" && o.view == "by_month")
            .map(|o| o.rows),
        Some(0)
    );
    h.a.set_down(false);
    h.deliver().await;
    assert!(h
        .engine
        .metrics()
        .await
        .unwrap()
        .owed
        .iter()
        .all(|o| o.rows == 0));
}

#[tokio::test]
async fn a_sink_that_must_start_again_is_owed_the_whole_view() {
    let mut h = Harness::new(&[ITEMS]).await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    // A sink that was added to the view later, with its changes pruned.
    let owed = h.engine.metrics().await.unwrap().owed;
    assert!(owed.iter().all(|o| o.rows == 0));
    let engine = &h.engine;
    engine
        .conn
        .execute("DELETE FROM acks WHERE sink = 'a'", ())
        .await
        .unwrap();
    engine
        .conn
        .execute("UPDATE pruned SET upto = 5 WHERE view = 'items'", ())
        .await
        .unwrap();
    let owed = engine.metrics().await.unwrap().owed;
    let a = owed
        .iter()
        .find(|o| o.sink == "a" && o.view == "items")
        .unwrap();
    assert_eq!(a.rows, 2);
}

#[tokio::test]
async fn delivery_reports_rows_sent_failures_and_catching_up() {
    let mut h = Harness::new(&[ITEMS]).await;
    let status = h.engine.status();
    h.a.set_down(true);
    h.push(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    // Run the worker the way the process does.
    let worker = h.engine.spawn_delivery("a".into(), h.a.clone());
    let wait = async {
        while status
            .sinks()
            .iter()
            .find(|(id, _)| id == "a")
            .unwrap()
            .1
            .failures
            == 0
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .unwrap();
    let sink = status
        .sinks()
        .into_iter()
        .find(|(id, _)| id == "a")
        .unwrap()
        .1;
    assert!(sink.failing && sink.last_ok.is_none() && sink.rows == 0);

    h.a.set_down(false);
    let wait = async {
        while status
            .sinks()
            .iter()
            .find(|(id, _)| id == "a")
            .unwrap()
            .1
            .last_ok
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .unwrap();
    let sink = status
        .sinks()
        .into_iter()
        .find(|(id, _)| id == "a")
        .unwrap()
        .1;
    assert!(!sink.failing && sink.rows == 2, "{sink:?}");
    assert!(!sink.stopped);

    // A worker that ends says so.
    worker.abort();
    let _ = worker.await;
    let wait = async {
        while !status
            .sinks()
            .iter()
            .find(|(id, _)| id == "a")
            .unwrap()
            .1
            .stopped
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .unwrap();
}

#[test]
fn the_http_page_is_off_unless_asked_for() {
    let text = types_yaml(":memory:", "", "");
    assert_eq!(Config::parse(&text).unwrap().http, None);

    let short = format!("http: 127.0.0.1:9090\n{text}");
    let page = Config::parse(&short).unwrap().http.unwrap();
    assert_eq!(page.listen.to_string(), "127.0.0.1:9090");
    assert_eq!(page.limits, c2s_core::Limits::default());

    let full =
        format!("http:\n  listen: '[::1]:8080'\n  max_pending: 50\n  stuck_after: 30\n{text}");
    let page = Config::parse(&full).unwrap().http.unwrap();
    assert_eq!(page.listen.to_string(), "[::1]:8080");
    assert_eq!(page.limits.max_pending, 50);
    assert_eq!(page.limits.stuck_after, Duration::from_secs(30));
}

#[test]
fn a_bad_http_setting_is_refused() {
    let text = types_yaml(":memory:", "", "");
    for bad in [
        "http: localhost",
        "http: 9090",
        "http: {listen: '127.0.0.1:1', stuck_after: 0}",
        "http: {listen: '127.0.0.1:1', unknown: 1}",
        "http: {max_pending: 1}",
    ] {
        let error = Config::parse(&format!("{bad}\n{text}")).unwrap_err();
        assert!(!error.is_empty(), "{bad}");
    }
    let error = Config::parse(&format!("http: localhost\n{text}")).unwrap_err();
    assert!(error.contains("127.0.0.1:9090"), "{error}");
}

const ITEMS_AB: &str = r#"
  - {name: items, from: item, fields: [id, label, created], key: [id], sinks: [a, b]}"#;

fn leak(s: String) -> &'static str {
    Box::leak(s.into_boxed_str())
}

/// A harness whose first sink has `rows` items, and whose second sink is new,
/// so that it gets a snapshot. The engine reads in chunks of `chunk` rows.
async fn harness_with_new_sink(state: &str, rows: usize, chunk: usize) -> Harness {
    let mut h = Harness::with(Engine::open(config(state, &[ITEMS])).await.unwrap()).await;
    let ops: Vec<Op> = (0..rows)
        .map(|i| Put(leak(format!("id-{i:03}")), ALPHA, JAN))
        .collect();
    h.run(&ops).await;
    drop(h.engine);
    let engine = Engine::open(config(state, &[ITEMS_AB]))
        .await
        .unwrap()
        .with_max_rows(chunk);
    Harness {
        a: h.a,
        ..Harness::with(engine).await
    }
}

#[tokio::test]
async fn a_snapshot_is_sent_in_chunks_that_hold_every_row_once() {
    let state = temp_state("chunks");
    let h = harness_with_new_sink(&state, 25, 4).await;
    h.deliver().await;
    // 25 rows in chunks of 4 is 7 parts, and no part is bigger than a chunk.
    assert_eq!(h.b.parts("items"), (7, 4));
    assert_eq!(h.b.rows("items").len(), 25);
    assert_eq!(h.b.rows("items"), h.a.rows("items"));
    assert_eq!(
        h.b.position("items").await.unwrap(),
        h.engine.batch().await.unwrap()
    );
    // Nothing more is sent on the next round.
    h.deliver().await;
    assert_eq!(h.b.parts("items"), (7, 4));
    clean(&state);
}

#[tokio::test]
async fn a_snapshot_that_failed_halfway_is_sent_again_from_the_start() {
    let state = temp_state("halfway");
    let h = harness_with_new_sink(&state, 10, 3).await;
    // The sink goes down after the first part.
    struct DownAfterOne {
        inner: Arc<MemorySink>,
        parts: std::sync::atomic::AtomicUsize,
    }
    #[async_trait]
    impl Sink for DownAfterOne {
        async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
            self.inner.prepare(schema).await
        }
        async fn position(&self, view: &str) -> Result<u64, SinkError> {
            self.inner.position(view).await
        }
        async fn apply(
            &self,
            schema: &ViewSchema,
            batch: u64,
            changes: &[Change],
        ) -> Result<(), SinkError> {
            self.inner.apply(schema, batch, changes).await
        }
        async fn apply_part(
            &self,
            schema: &ViewSchema,
            changes: &[Change],
        ) -> Result<(), SinkError> {
            if self.parts.fetch_add(1, Ordering::SeqCst) >= 1 {
                return Err(SinkError::Backend("down".into()));
            }
            self.inner.apply_part(schema, changes).await
        }
    }
    let flaky = DownAfterOne {
        inner: h.b.clone(),
        parts: Default::default(),
    };
    assert!(h.engine.deliver("b", &flaky).await.is_err());
    // Some rows are there, and the position was not recorded.
    assert_eq!(h.b.rows("items").len(), 3);
    assert_eq!(h.b.position("items").await.unwrap(), 0);
    // The sink is back: everything is sent, from the start.
    h.deliver().await;
    assert_eq!(h.b.rows("items"), h.a.rows("items"));
    assert!(h.b.position("items").await.unwrap() > 0);
    clean(&state);
}

#[tokio::test]
async fn changes_made_while_a_snapshot_is_read_end_up_in_the_sink() {
    let state = temp_state("meanwhile");
    let mut h = harness_with_new_sink(&state, 12, 3).await;
    // While the second part is sent, documents change: one is edited, one
    // deleted, one added, in the first rows, the last ones and a new one.
    let edits = h.changes(&[
        Put("id-000", BETA, FEB),
        Delete("id-011"),
        Put("id-005", BETA, FEB),
        Put("zzz-new", ALPHA, JAN),
    ]);
    struct Interfering {
        inner: Arc<MemorySink>,
        engine: Arc<Engine>,
        edits: StdMutex<Option<Vec<DocChange>>>,
        parts: std::sync::atomic::AtomicUsize,
    }
    #[async_trait]
    impl Sink for Interfering {
        async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
            self.inner.prepare(schema).await
        }
        async fn position(&self, view: &str) -> Result<u64, SinkError> {
            self.inner.position(view).await
        }
        async fn apply(
            &self,
            schema: &ViewSchema,
            batch: u64,
            changes: &[Change],
        ) -> Result<(), SinkError> {
            self.inner.apply(schema, batch, changes).await
        }
        async fn apply_part(
            &self,
            schema: &ViewSchema,
            changes: &[Change],
        ) -> Result<(), SinkError> {
            self.inner.apply_part(schema, changes).await?;
            if self.parts.fetch_add(1, Ordering::SeqCst) == 1 {
                let changes = self.edits.lock().unwrap().take().unwrap();
                let batch = Batch {
                    seq: "meanwhile".into(),
                    changes,
                };
                self.engine.apply_batch("item", &batch).await.unwrap();
            }
            Ok(())
        }
    }
    let sink = Interfering {
        inner: h.b.clone(),
        engine: h.engine.clone(),
        edits: StdMutex::new(Some(edits)),
        parts: Default::default(),
    };
    h.engine.deliver("b", &sink).await.unwrap();
    h.deliver().await;
    h.deliver().await;
    // Sink a got the same changes the usual way, one batch at a time.
    let truth = sorted(h.a.rows("items"));
    assert_eq!(truth.len(), 12);
    assert!(truth.iter().any(|r| r[0] == text(Some("zzz-new"))));
    assert!(!truth.iter().any(|r| r[0] == text(Some("id-011"))));
    assert_eq!(sorted(h.b.rows("items")), truth);
    clean(&state);
}

#[tokio::test]
async fn metrics_do_not_wait_for_the_engine_lock() {
    let state = temp_state("metrics-lock");
    let mut h = Harness::with(Engine::open(config(&state, &[ITEMS])).await.unwrap()).await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    // Somebody holds the lock, as a long batch does. The scrape still answers.
    let guard = h.engine.lock.lock().await;
    let answer = tokio::time::timeout(Duration::from_secs(5), h.engine.metrics()).await;
    drop(guard);
    let metrics = answer.expect("metrics waited for the lock").unwrap();
    assert_eq!(metrics.views, [("items".to_string(), 2)]);
    assert_eq!(metrics.sources, [("item".to_string(), 2)]);
    clean(&state);
}

#[tokio::test]
async fn an_extreme_that_is_read_again_keeps_to_its_filter() {
    const FILTERED: &str = r#"
  - name: first_alpha
    from: item
    sinks: [a]
    group_by:
      - {name: owner, expr: owner_id}
    aggregates:
      - {name: first_jan, min: created, type: timestamp, where: "label = 'alpha'"}
      - {name: last_any, max: created, type: timestamp}"#;
    let mut h = Harness::new(&[FILTERED]).await;
    let row = |h: &Harness| h.a.rows("first_alpha");
    let ts = |s: &str| Text(format!("{s} 00:00:00"));
    h.run(&[
        PutOwner("a", ALPHA, JAN, "o1"),
        // Earlier than both, but not alpha: it is left out of the first.
        PutOwner("b", BETA, Some("2026-01-05"), "o1"),
        PutOwner("c", ALPHA, FEB, "o1"),
    ])
    .await;
    assert_eq!(
        row(&h),
        [[Text("o1".into()), ts("2026-01-10"), ts("2026-02-10")]]
    );
    // The first alpha goes: the next alpha is the answer, not the beta.
    h.run(&[Delete("a")]).await;
    assert_eq!(
        row(&h),
        [[Text("o1".into()), ts("2026-02-10"), ts("2026-02-10")]]
    );
    // The last goes too: the other extreme is read again, over every row.
    h.run(&[Delete("c")]).await;
    assert_eq!(row(&h), [[Text("o1".into()), Null, ts("2026-01-05")]]);
    h.run(&[Delete("b")]).await;
    assert!(row(&h).is_empty());
}

#[tokio::test]
async fn a_purge_bigger_than_a_page_removes_exactly_what_was_not_read_again() {
    let mut h = Harness::new(&[ITEMS]).await;
    let ids: Vec<&'static str> = (0..1200).map(|i| leak(format!("doc-{i:04}"))).collect();
    for chunk in ids.chunks(400) {
        let ops: Vec<Op> = chunk.iter().map(|id| Put(id, ALPHA, JAN)).collect();
        h.run(&ops).await;
    }
    assert_eq!(h.a.rows("items").len(), 1200);
    assert!(h.engine.reprocess("item").await.unwrap());
    // The job reads the first 100 again, and the feed has no more.
    let again: Vec<Op> = ids[..100].iter().map(|id| Put(id, ALPHA, JAN)).collect();
    let changes = h.changes(&again);
    let batch = Batch {
        seq: "again".into(),
        changes,
    };
    h.engine.apply_backfill("item", &batch).await.unwrap();
    let purged = h.engine.finish_backfill("item").await.unwrap();
    assert_eq!(purged, 1100);
    h.deliver().await;
    let rows = h.a.rows("items");
    assert_eq!(rows.len(), 100);
    assert!(rows.iter().all(|r| match &r[0] {
        Text(id) => id.as_str() < "doc-0100",
        _ => false,
    }));
    assert!(h.engine.backfill("item").await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_metrics_at_once_all_answer() {
    let state = temp_state("metrics-many");
    let mut h = Harness::with(Engine::open(config(&state, &[ITEMS])).await.unwrap()).await;
    h.run(&[Put("a", ALPHA, JAN), Put("b", BETA, FEB)]).await;
    // /metrics and /readyz can both ask at the same moment, more than once.
    let tasks: Vec<_> = (0..16)
        .map(|_| {
            let engine = h.engine.clone();
            tokio::spawn(async move {
                let mut failed = vec![];
                for _ in 0..50 {
                    if let Err(e) = engine.metrics().await {
                        failed.push(e.to_string());
                    }
                }
                failed
            })
        })
        .collect();
    let mut failed = vec![];
    for task in tasks {
        failed.extend(task.await.unwrap());
    }
    assert!(
        failed.is_empty(),
        "{} failed: {:?}",
        failed.len(),
        failed.first()
    );
    clean(&state);
}

#[tokio::test]
async fn a_row_added_and_removed_while_a_snapshot_is_read_does_not_stay() {
    let state = temp_state("add-remove");
    let mut h = harness_with_new_sink(&state, 12, 3).await;
    // A row is added after the first part and removed after the second, so
    // both changes wait together in the outbox, and are added up to nothing.
    // The snapshot must not have the row, or the sink would keep it.
    let added = h.changes(&[Put("zzz-brief", ALPHA, JAN)]);
    let removed = h.changes(&[Delete("zzz-brief")]);
    struct Interfering {
        inner: Arc<MemorySink>,
        engine: Arc<Engine>,
        added: StdMutex<Option<Vec<DocChange>>>,
        removed: StdMutex<Option<Vec<DocChange>>>,
        parts: std::sync::atomic::AtomicUsize,
    }
    #[async_trait]
    impl Sink for Interfering {
        async fn prepare(&self, schema: &ViewSchema) -> Result<(), SinkError> {
            self.inner.prepare(schema).await
        }
        async fn position(&self, view: &str) -> Result<u64, SinkError> {
            self.inner.position(view).await
        }
        async fn apply(
            &self,
            schema: &ViewSchema,
            batch: u64,
            changes: &[Change],
        ) -> Result<(), SinkError> {
            self.inner.apply(schema, batch, changes).await
        }
        async fn apply_part(
            &self,
            schema: &ViewSchema,
            changes: &[Change],
        ) -> Result<(), SinkError> {
            self.inner.apply_part(schema, changes).await?;
            let seen = self.parts.fetch_add(1, Ordering::SeqCst);
            let step = match seen {
                0 => self.added.lock().unwrap().take().map(|c| ("added", c)),
                1 => self.removed.lock().unwrap().take().map(|c| ("removed", c)),
                _ => None,
            };
            if let Some((name, changes)) = step {
                let batch = Batch {
                    seq: name.into(),
                    changes,
                };
                self.engine.apply_batch("item", &batch).await.unwrap();
            }
            Ok(())
        }
    }
    let sink = Interfering {
        inner: h.b.clone(),
        engine: h.engine.clone(),
        added: StdMutex::new(Some(added)),
        removed: StdMutex::new(Some(removed)),
        parts: Default::default(),
    };
    h.engine.deliver("b", &sink).await.unwrap();
    h.deliver().await;
    h.deliver().await;
    let truth = sorted(h.a.rows("items"));
    assert_eq!(truth.len(), 12, "the brief row is gone from the view");
    assert_eq!(sorted(h.b.rows("items")), truth);
    clean(&state);
}

#[tokio::test]
async fn a_purge_counts_each_document_once_when_two_sources_hold_it() {
    let yaml = r#"
state: ":memory:"
feeds:
  - id: main
    selector: '{"selector": {}}'
    sources:
      - id: first
        where: doc->>'type' = 'item'
        fields:
          - {name: id, expr: "doc->>'_id'", type: text}
      - id: second
        where: doc->>'type' = 'item'
        fields:
          - {name: id, expr: "doc->>'_id'", type: text}
sinks:
  - {id: a, type: sqlite, path: a.db}
views:
  - {name: one, from: first, key: [id], sinks: [a]}
  - {name: two, from: second, key: [id], sinks: [a]}
"#;
    let engine = Engine::open(Config::parse(yaml).unwrap()).await.unwrap();
    let changes: Vec<DocChange> = (0..10)
        .map(|i| DocChange {
            id: format!("d{i}"),
            rev: "1-x".into(),
            deleted: false,
            doc: json!({"_id": format!("d{i}"), "type": "item"}),
        })
        .collect();
    engine
        .apply_batch(
            "main",
            &Batch {
                seq: "1".into(),
                changes,
            },
        )
        .await
        .unwrap();
    assert!(engine.reprocess("main").await.unwrap());
    assert_eq!(engine.finish_backfill("main").await.unwrap(), 10);
    assert!(engine.view_rows("one").await.unwrap().is_empty());
    assert!(engine.view_rows("two").await.unwrap().is_empty());
}

const LOWEST: &str = r#"  - name: lowest
    from: item
    group_by: [{name: grp, expr: grp}]
    aggregates: [{name: low, min: n, type: integer}]
    sinks: [a]"#;

/// A config of one source and a copy view, and the given views after it.
fn index_config(state: &str, views: &str) -> Config {
    Config::parse(&format!(
        r#"
state: {state}
feeds:
  - id: main
    selector: '{{"selector": {{}}}}'
    sources:
      - id: item
        fields:
          - {{name: id, expr: "doc->>'_id'", type: text}}
          - {{name: grp, expr: "doc->>'grp'", type: text}}
          - {{name: n, expr: "doc->>'n'", type: integer}}
sinks:
  - {{id: a, type: sqlite, path: a.db}}
views:
  - {{name: copy, from: item, key: [id], sinks: [a]}}
{views}
"#
    ))
    .unwrap()
}

/// The names of the indexes in a state file.
async fn index_names(state: &str) -> Vec<String> {
    let db = libsql::Builder::new_local(state).build().await.unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query("SELECT name FROM sqlite_master WHERE type = 'index'", ())
        .await
        .unwrap();
    let mut names = vec![];
    while let Some(row) = rows.next().await.unwrap() {
        names.push(row.get::<String>(0).unwrap());
    }
    names
}

#[tokio::test]
async fn the_group_index_of_an_earlier_version_is_dropped() {
    let state = temp_state("old-group-index");
    drop(Engine::open(index_config(&state, LOWEST)).await.unwrap());
    // What an earlier version left behind.
    let db = libsql::Builder::new_local(&state).build().await.unwrap();
    db.connect()
        .unwrap()
        .execute("CREATE INDEX v_lowest__groups ON feed_item (grp)", ())
        .await
        .unwrap();
    drop(db);
    drop(Engine::open(index_config(&state, LOWEST)).await.unwrap());
    let names = index_names(&state).await;
    assert!(
        !names.contains(&"v_lowest__groups".to_string()),
        "{names:?}"
    );
    assert!(
        names.contains(&"v_lowest__low__extreme".to_string()),
        "{names:?}"
    );
    clean(&state);
}

#[tokio::test]
async fn the_indexes_of_a_view_taken_out_of_the_config_are_dropped() {
    let state = temp_state("removed-view-index");
    drop(Engine::open(index_config(&state, LOWEST)).await.unwrap());
    assert!(index_names(&state)
        .await
        .contains(&"v_lowest__low__extreme".to_string()));
    drop(Engine::open(index_config(&state, "")).await.unwrap());
    let names = index_names(&state).await;
    assert!(!names.iter().any(|n| n.ends_with("__extreme")), "{names:?}");
    clean(&state);
}
