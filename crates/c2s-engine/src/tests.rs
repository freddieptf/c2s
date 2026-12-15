use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex as StdMutex;

use async_trait::async_trait;
use c2s_core::contract::Inspect;
use c2s_core::{plan, Column, DocChange};
use serde_json::json;

use super::*;
use crate::config::SinkKind;
use Value::{Integer, Null, Real, Text};

// ---- an in-memory sink, checked against the shared contract ----

#[derive(Default)]
struct MemorySink {
    views: StdMutex<HashMap<String, MemView>>,
    down: AtomicBool,
    /// Calls that reached a view, and the changes they carried.
    calls: StdMutex<HashMap<String, (usize, usize)>>,
}

struct MemView {
    columns: Vec<Column>,
    rows: Vec<Vec<Value>>,
    position: u64,
}

impl MemorySink {
    fn rows(&self, view: &str) -> Vec<Vec<Value>> {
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
        match views.get(&schema.name) {
            Some(view) if view.columns != schema.columns => Err(SinkError::Layout(format!(
                "{} has other columns",
                schema.name
            ))),
            Some(_) => Ok(()),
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
        if self.down.load(Ordering::SeqCst) {
            return Err(SinkError::Backend("down".into()));
        }
        {
            let mut calls = self.calls.lock().unwrap();
            let entry = calls.entry(schema.name.clone()).or_default();
            entry.0 += 1;
            entry.1 += changes.len();
        }
        let plan = plan(schema, changes)?;
        let mut views = self.views.lock().unwrap();
        let view = views.get_mut(&schema.name).expect("prepared");
        if batch <= view.position {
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
        view.position = batch;
        Ok(())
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
      - {name: patient_id, expr: "doc->'fields'->>'patient_id'", type: text}
      - {name: place_of_death, expr: "doc->'fields'->'group_death'->>'place_of_death'", type: text}
      - {name: date_of_death, expr: "doc->'fields'->'group_death'->>'date_of_death'", type: timestamp}
"#;

const DEATHS: &str = r#"
  - {name: deaths, from: death_report, fields: [id, place_of_death, date_of_death], key: [id], sinks: [a]}"#;
const BY_MONTH: &str = r#"
  - name: by_month
    from: death_report
    sinks: [a, b]
    group_by:
      - {name: month, expr: "strftime('%Y-%m', date_of_death)"}
    aggregates:
      - {name: home, count: patient_id, where: "place_of_death = 'home'"}
      - {name: facility, count: patient_id, where: "place_of_death = 'health_facility'"}"#;
const BY_PLACE: &str = r#"
  - name: by_place
    from: death_report
    sinks: [a]
    group_by:
      - {name: place, expr: place_of_death}
    aggregates:
      - {name: total, sum: "CAST(strftime('%m', date_of_death) AS INTEGER)"}
      - {name: deaths, count: id}"#;

fn yaml(state: &str, views: &[&str]) -> String {
    format!(
        "state: {state:?}
feeds:
  - id: death_report
    selector: '{{\"selector\": {{\"form\": \"death_report\"}}}}'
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
    PutPatient(
        &'static str,
        Option<&'static str>,
        Option<&'static str>,
        &'static str,
    ),
    Delete(&'static str),
}
use Op::{Delete, Put, PutPatient};

const HOME: Option<&str> = Some("home");
const HF: Option<&str> = Some("health_facility");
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
                let (id, patient, place, date, deleted) = match op {
                    Put(id, place, date) => (*id, format!("p-{id}"), *place, *date, false),
                    PutPatient(id, place, date, patient) => {
                        (*id, patient.to_string(), *place, *date, false)
                    }
                    Delete(id) => (*id, String::new(), None, None, true),
                };
                let doc = if deleted {
                    json!({"_id": id, "_rev": rev, "_deleted": true})
                } else {
                    json!({"_id": id, "_rev": rev, "fields": {
                        "patient_id": patient,
                        "group_death": {"place_of_death": place, "date_of_death": date}}})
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
        self.engine.apply_batch("death_report", &batch).await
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

fn sorted(mut rows: Vec<Vec<Value>>) -> Vec<Vec<Value>> {
    rows.sort_by_key(|r| format!("{r:?}"));
    rows
}

fn text(s: Option<&str>) -> Value {
    s.map_or(Null, |s| Text(s.into()))
}

fn timestamp(s: Option<&str>) -> Value {
    s.map_or(Null, |s| Text(format!("{s} 00:00:00")))
}

fn expected_deaths(model: &Model, normalized: bool) -> Vec<Vec<Value>> {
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
        totals.0 += i64::from(*place == HOME);
        totals.1 += i64::from(*place == HF);
    }
    let rows = months
        .into_iter()
        .map(|(month, (home, facility))| {
            vec![month.map_or(Null, Text), Integer(home), Integer(facility)]
        })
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
        .map(|(place, (total, deaths))| vec![text(place), Real(total), Integer(deaths)])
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
    let all = [DEATHS, BY_MONTH, BY_PLACE];
    let has = |name: &str| h.engine.config().views.iter().any(|v| v.name == name);
    let _ = all;
    if has("deaths") {
        assert_eq!(
            sorted(h.engine.view_rows("deaths").await.unwrap()),
            expected_deaths(model, false),
            "{context}: engine deaths"
        );
        assert_eq!(
            h.a.rows("deaths"),
            expected_deaths(model, true),
            "{context}: sink deaths"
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
    let mut h = Harness::new(&[DEATHS]).await;
    h.run(&[Put("a", HOME, JAN), Put("b", HF, FEB)]).await;
    check(&h, &model(&[("a", HOME, JAN), ("b", HF, FEB)]), "inserted").await;

    h.run(&[Put("a", HF, FEB)]).await;
    check(&h, &model(&[("a", HF, FEB), ("b", HF, FEB)]), "updated").await;

    h.run(&[Delete("a")]).await;
    check(&h, &model(&[("b", HF, FEB)]), "deleted").await;
}

#[tokio::test]
async fn the_last_change_to_a_document_in_a_batch_wins() {
    let mut h = Harness::new(&[DEATHS, BY_MONTH]).await;
    h.run(&[Put("a", HOME, JAN), Put("a", HF, FEB)]).await;
    check(&h, &model(&[("a", HF, FEB)]), "two changes").await;
    h.run(&[Put("b", HOME, JAN), Delete("b")]).await;
    check(&h, &model(&[("a", HF, FEB)]), "created and deleted").await;
}

#[tokio::test]
async fn aggregates_follow_documents() {
    let mut h = Harness::new(&[BY_MONTH, BY_PLACE]).await;
    h.run(&[Put("a", HOME, JAN), Put("b", HOME, JAN), Put("c", HF, FEB)])
        .await;
    check(
        &h,
        &model(&[("a", HOME, JAN), ("b", HOME, JAN), ("c", HF, FEB)]),
        "counted",
    )
    .await;

    // A report moves to another group.
    h.run(&[Put("a", HF, FEB)]).await;
    check(
        &h,
        &model(&[("a", HF, FEB), ("b", HOME, JAN), ("c", HF, FEB)]),
        "moved",
    )
    .await;

    // A group with no reports left disappears.
    h.run(&[Delete("b"), Delete("a")]).await;
    check(&h, &model(&[("c", HF, FEB)]), "emptied").await;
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
    let mut h = Harness::new(&[DEATHS, BY_MONTH, BY_PLACE]).await;
    let ops = [Put("a", HOME, JAN), Put("b", HF, FEB)];
    h.run(&ops).await;
    let outbox = h.engine.outbox_len().await.unwrap();
    h.run(&ops).await;
    check(&h, &model(&[("a", HOME, JAN), ("b", HF, FEB)]), "replayed").await;
    assert_eq!(
        h.engine.outbox_len().await.unwrap(),
        outbox,
        "nothing new for the sinks"
    );
}

#[tokio::test]
async fn edits_that_do_not_touch_a_view_send_it_nothing() {
    let mut h = Harness::new(&[DEATHS]).await;
    h.run(&[Put("a", HOME, JAN)]).await;
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    let batch = h.engine.batch().await.unwrap();
    // Only the patient changes, and the view does not have it.
    h.run(&[PutPatient("a", HOME, JAN, "someone-else")]).await;
    assert_eq!(h.engine.batch().await.unwrap(), batch + 1);
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    check(&h, &model(&[("a", HOME, JAN)]), "unchanged").await;
}

#[tokio::test]
async fn a_failed_batch_changes_nothing() {
    let broken = r#"
  - name: broken
    from: death_report
    sinks: [a]
    group_by:
      - {name: place, expr: place_of_death}
    aggregates:
      - {name: total, sum: no_such_column}"#;
    let mut h = Harness::new(&[DEATHS, broken]).await;
    let error = h.try_push(&[Put("a", HOME, JAN)]).await.unwrap_err();
    assert!(error.to_string().contains("no_such_column"), "{error}");
    assert_eq!(h.engine.batch().await.unwrap(), 0);
    assert_eq!(h.engine.seq("death_report").await.unwrap(), None);
    assert!(h.engine.view_rows("deaths").await.unwrap().is_empty());
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
}

#[tokio::test]
async fn a_sink_that_is_down_catches_up_and_the_outbox_empties() {
    let mut h = Harness::new(&[DEATHS, BY_MONTH]).await;
    h.run(&[Put("a", HOME, JAN)]).await;
    h.a.set_down(true);
    h.push(&[Put("b", HF, FEB)]).await;
    h.push(&[Put("a", HF, FEB), Delete("b")]).await;
    h.push(&[Put("c", HOME, JAN)]).await;
    assert!(h.engine.deliver("a", &*h.a).await.is_err());
    // Sink b was not affected.
    h.engine.deliver("b", &*h.b).await.unwrap();
    let expected = model(&[("a", HF, FEB), ("c", HOME, JAN)]);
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
    from: death_report
    sinks: [a]
    group_by:
      - {name: month, expr: "strftime('%Y-%m', date_of_death)"}
    aggregates:
      - {name: home, count: patient_id, where: "place_of_death = 'home'"}
      - {name: facility, count: patient_id, where: "place_of_death = 'health_facility'"}"#;
    let mut h = Harness::with(Engine::open(config(&state, &[one_sink])).await.unwrap()).await;
    h.run(&[Put("a", HOME, JAN), Put("b", HF, FEB)]).await;
    h.run(&[Put("a", HF, FEB), Put("c", HOME, JAN)]).await;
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
    let expected = model(&[("a", HF, FEB), ("b", HF, FEB), ("c", HOME, JAN)]);
    check(&h2, &expected, "snapshot").await;
    h2.run(&[Put("d", HOME, FEB)]).await;
    check(
        &h2,
        &model(&[
            ("a", HF, FEB),
            ("b", HF, FEB),
            ("c", HOME, JAN),
            ("d", HOME, FEB),
        ]),
        "then changes",
    )
    .await;
    clean(&state);
}

#[tokio::test]
async fn a_sink_that_lost_its_data_gets_a_snapshot() {
    let mut h = Harness::new(&[DEATHS, BY_MONTH]).await;
    h.run(&[Put("a", HOME, JAN), Put("b", HF, FEB)]).await;
    h.run(&[Put("c", HOME, FEB)]).await;
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);

    h.a = Arc::new(MemorySink::default());
    h.engine.prepare_sink("a", &*h.a).await.unwrap();
    h.deliver().await;
    check(
        &h,
        &model(&[("a", HOME, JAN), ("b", HF, FEB), ("c", HOME, FEB)]),
        "restored",
    )
    .await;
}

#[tokio::test]
async fn work_resumes_after_a_restart() {
    let state = temp_state("restart");
    let mut h = Harness::with(
        Engine::open(config(&state, &[DEATHS, BY_MONTH]))
            .await
            .unwrap(),
    )
    .await;
    h.run(&[Put("a", HOME, JAN)]).await;
    // Applied, but not yet delivered, when the process stops.
    h.push(&[Put("b", HF, FEB), Put("a", HF, JAN)]).await;
    let (a, b) = (h.a.clone(), h.b.clone());
    let (seq, batches) = (h.engine.seq("death_report").await.unwrap(), h.batches);
    drop(h);

    let engine = Engine::open(config(&state, &[DEATHS, BY_MONTH]))
        .await
        .unwrap();
    assert_eq!(engine.seq("death_report").await.unwrap(), seq);
    assert_eq!(engine.batch().await.unwrap(), batches);
    let mut h = Harness {
        a,
        b,
        ..Harness::with(engine).await
    };
    h.deliver().await;
    check(
        &h,
        &model(&[("a", HF, JAN), ("b", HF, FEB)]),
        "after restart",
    )
    .await;
    h.run(&[Put("c", HOME, FEB)]).await;
    check(
        &h,
        &model(&[("a", HF, JAN), ("b", HF, FEB), ("c", HOME, FEB)]),
        "and on",
    )
    .await;
    clean(&state);
}

#[tokio::test]
async fn a_view_added_later_is_filled_from_the_stored_rows() {
    let state = temp_state("late-view");
    let mut h = Harness::with(Engine::open(config(&state, &[DEATHS])).await.unwrap()).await;
    h.run(&[Put("a", HOME, JAN), Put("b", HF, FEB)]).await;
    h.run(&[Put("c", HOME, FEB), Delete("b")]).await;
    let a = h.a.clone();
    drop(h);

    let engine = Engine::open(config(&state, &[DEATHS, BY_MONTH, BY_PLACE]))
        .await
        .unwrap();
    let mut h = Harness {
        a,
        ..Harness::with(engine).await
    };
    h.engine.prepare_sink("a", &*h.a).await.unwrap();
    h.deliver().await;
    check(&h, &model(&[("a", HOME, JAN), ("c", HOME, FEB)]), "filled").await;
    h.run(&[Put("d", HF, JAN)]).await;
    check(
        &h,
        &model(&[("a", HOME, JAN), ("c", HOME, FEB), ("d", HF, JAN)]),
        "kept up",
    )
    .await;
    clean(&state);
}

#[tokio::test]
async fn a_changed_definition_is_refused() {
    let state = temp_state("changed");
    let mut h = Harness::with(Engine::open(config(&state, &[BY_MONTH])).await.unwrap()).await;
    h.run(&[Put("a", HOME, JAN)]).await;
    drop(h);

    let edited = BY_MONTH.replace("place_of_death = 'home'", "place_of_death = 'clinic'");
    let error = Engine::open(config(&state, &[&edited]))
        .await
        .err()
        .expect("refused");
    assert!(matches!(error, EngineError::Changed(_)), "{error}");
    assert!(error.to_string().contains("by_month"));

    // Which sinks receive a view is not part of its definition.
    let moved = BY_MONTH.replace("sinks: [a, b]", "sinks: [b]");
    Engine::open(config(&state, &[&moved])).await.unwrap();

    let other_field =
        yaml(&state, &[BY_MONTH]).replace("\"doc->>'_id'\"", "\"lower(doc->>'_id')\"");
    let error = Engine::open(Config::parse(&other_field).unwrap())
        .await
        .err()
        .expect("refused");
    assert!(error.to_string().contains("feed death_report"), "{error}");
    clean(&state);
}

#[tokio::test]
async fn background_delivery_keeps_sinks_current_and_retries() {
    let mut h = Harness::new(&[DEATHS, BY_MONTH]).await;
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

    h.push(&[Put("a", HOME, JAN)]).await;
    wait_for(
        h.b.clone(),
        "by_month",
        expected_months(&model(&[("a", HOME, JAN)])),
    )
    .await;

    h.a.set_down(true);
    h.push(&[Put("b", HF, FEB)]).await;
    h.push(&[Put("c", HOME, FEB)]).await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    h.a.set_down(false);
    let expected = model(&[("a", HOME, JAN), ("b", HF, FEB), ("c", HOME, FEB)]);
    wait_for(h.a.clone(), "deaths", expected_deaths(&expected, true)).await;
    wait_for(h.b.clone(), "by_month", expected_months(&expected)).await;
    for task in tasks {
        task.abort();
    }
}

#[tokio::test]
async fn views_without_sinks_keep_no_outbox() {
    let nobody = DEATHS.replace("sinks: [a]", "sinks: []");
    let mut h = Harness::new(&[&nobody]).await;
    h.run(&[Put("a", HOME, JAN)]).await;
    h.run(&[Put("a", HF, FEB)]).await;
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    assert_eq!(
        sorted(h.engine.view_rows("deaths").await.unwrap()),
        expected_deaths(&model(&[("a", HF, FEB)]), false)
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
            &[DEATHS, BY_MONTH, BY_PLACE],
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
                            [HOME, HF, None][random(3)],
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
                    Put(id, place, date) | PutPatient(id, place, date, _) => {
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
        Engine::open(config(&state, &[DEATHS, BY_PLACE]))
            .await
            .unwrap(),
    )
    .await;
    h.run(&[Put("a", HOME, JAN), Put("b", HOME, FEB)]).await;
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
            "SELECT place, total, deaths, typeof(total), typeof(deaths) FROM by_place",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<String>(0).unwrap(), "home");
    assert_eq!(row.get::<f64>(1).unwrap(), 2.0);
    assert_eq!(row.get::<i64>(2).unwrap(), 1);
    assert_eq!(
        (row.get::<String>(3).unwrap(), row.get::<String>(4).unwrap()),
        ("real".into(), "integer".into())
    );
    let mut rows = conn
        .query("SELECT id, date_of_death FROM deaths", ())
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
    let config = config(":memory:", &[DEATHS, BY_MONTH, BY_PLACE]);
    assert_eq!(config.views.len(), 3);
    let by_place = &config.views[2];
    let feed = config.feed("death_report").unwrap();
    let types: Vec<ColumnType> = by_place.schema(feed).columns.iter().map(|c| c.ty).collect();
    assert_eq!(
        types,
        [ColumnType::Text, ColumnType::Real, ColumnType::Integer]
    );

    // A view without `sinks` goes to every sink.
    let everywhere = DEATHS.replace(", sinks: [a]", "");
    assert_eq!(
        self::config(":memory:", &[&everywhere]).views[0].sinks,
        ["a", "b"]
    );
    assert_eq!(
        Config::parse(&yaml(":memory:", &[DEATHS]).replace("state: \":memory:\"\n", ""))
            .unwrap()
            .state,
        "c2s-state.sqlite"
    );
}

#[test]
fn config_rejects_mistakes() {
    let bad = |views: &[&str]| Config::parse(&yaml(":memory:", views));
    assert!(bad(&[DEATHS]).is_ok());
    for (what, view) in [
        (
            "unknown feed",
            DEATHS.replace("from: death_report", "from: nope"),
        ),
        (
            "unknown sink",
            DEATHS.replace("sinks: [a]", "sinks: [nope]"),
        ),
        (
            "unknown field",
            DEATHS.replace("[id, place_of_death", "[id, nope"),
        ),
        ("no key", DEATHS.replace("key: [id], ", "")),
        (
            "key outside columns",
            DEATHS.replace("key: [id]", "key: [patient_id]"),
        ),
        (
            "unknown function",
            BY_MONTH.replace(
                "count: patient_id, where: \"place_of_death = 'home'\"",
                "max: patient_id",
            ),
        ),
        (
            "both functions",
            BY_MONTH.replace(
                "{name: home, count: patient_id,",
                "{name: home, count: id, sum: id,",
            ),
        ),
        (
            "bad type",
            BY_PLACE.replace(
                "{name: place, expr: place_of_death}",
                "{name: place, expr: place_of_death, type: varchar}",
            ),
        ),
        (
            "text total",
            BY_PLACE.replace(
                "{name: deaths, count: id}",
                "{name: deaths, count: id, type: text}",
            ),
        ),
        (
            "reserved name",
            DEATHS.replace("name: deaths", "name: _deaths"),
        ),
        (
            "odd characters",
            DEATHS.replace("name: deaths", "name: \"a b\""),
        ),
        (
            "unknown setting",
            DEATHS.replace("key: [id]", "key: [id], colour: red"),
        ),
    ] {
        assert!(bad(&[&view]).is_err(), "{what}");
    }
    assert!(bad(&[DEATHS, DEATHS]).is_err(), "duplicate view");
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
        SinkKind::Postgres { url_env, schema } => {
            assert_eq!((url_env.as_str(), schema.as_str()), ("PG_URL", "c2s"))
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn the_example_config_is_valid() {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../stream.example.yml"
    ))
    .unwrap();
    let config = Config::parse(&text).unwrap();
    assert_eq!(config.sinks.len(), 2);
    assert_eq!(config.views.len(), 2);
}

#[test]
fn selectors_also_match_deletions() {
    let config = config(":memory:", &[DEATHS]);
    let body: serde_json::Value = serde_json::from_str(&config.feeds[0].selector).unwrap();
    assert_eq!(
        body,
        json!({"selector": {"$or": [{"form": "death_report"}, {"_deleted": true}]}})
    );

    // Other keys of the request body are kept.
    let with_fields = yaml(":memory:", &[DEATHS]).replace(
        "'{\"selector\": {\"form\": \"death_report\"}}'",
        "'{\"selector\": {\"form\": \"x\"}, \"fields\": [\"_id\"]}'",
    );
    let body: serde_json::Value =
        serde_json::from_str(&Config::parse(&with_fields).unwrap().feeds[0].selector).unwrap();
    assert_eq!(body["fields"], json!(["_id"]));

    for bad in ["not json", "[]", "{}", "{\"selector\": 1}"] {
        let text = yaml(":memory:", &[DEATHS]).replace(
            "'{\"selector\": {\"form\": \"death_report\"}}'",
            &format!("'{bad}'"),
        );
        assert!(Config::parse(&text).is_err(), "{bad}");
    }
}

#[tokio::test]
async fn a_sink_that_fell_behind_gets_one_call_with_the_result() {
    let mut h = Harness::new(&[DEATHS, BY_MONTH]).await;
    // Ten batches that move one report around and finish with it gone, and
    // another that stays.
    h.push(&[Put("keep", HOME, JAN)]).await;
    for i in 0..8 {
        h.push(&[Put("gone", [HOME, HF][i % 2], [JAN, FEB][i % 2])])
            .await;
    }
    h.push(&[Delete("gone")]).await;
    h.deliver().await;
    check(&h, &model(&[("keep", HOME, JAN)]), "caught up").await;

    assert_eq!(h.a.calls("deaths").0, 1, "one call for ten batches");
    assert_eq!(h.a.calls("by_month").0, 1);
    // The report that came and went costs the sink nothing.
    assert_eq!(h.a.calls("deaths").1, 1);
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    assert_eq!(h.a.views.lock().unwrap()["deaths"].position, 10);
}

#[tokio::test]
async fn the_call_size_is_capped_in_whole_batches() {
    let mut h = Harness::new_with_rows(&[DEATHS], 3).await;
    for id in ["a", "b", "c", "d", "e", "f", "g"] {
        h.push(&[Put(id, HOME, JAN)]).await;
    }
    h.deliver().await;
    // One row per batch, so three batches per call: 3 + 3 + 1.
    assert_eq!(h.a.calls("deaths"), (3, 7));
    assert_eq!(h.a.views.lock().unwrap()["deaths"].position, 7);
    assert_eq!(h.a.rows("deaths").len(), 7);

    // A batch bigger than the cap is still sent whole.
    let mut h = Harness::new_with_rows(&[DEATHS], 1).await;
    h.push(&[
        Put("a", HOME, JAN),
        Put("b", HOME, JAN),
        Put("c", HOME, JAN),
    ])
    .await;
    h.deliver().await;
    assert_eq!(h.a.calls("deaths"), (1, 3));
}

#[tokio::test]
async fn changes_that_cancel_out_still_move_the_sink_forward() {
    let mut h = Harness::new(&[DEATHS]).await;
    h.push(&[Put("a", HOME, JAN)]).await;
    h.push(&[Delete("a")]).await;
    h.deliver().await;
    assert_eq!(h.a.views.lock().unwrap()["deaths"].position, 2);
    assert!(h.a.rows("deaths").is_empty());
    assert_eq!(h.engine.outbox_len().await.unwrap(), 0);
    // And the next change is not mistaken for a gap that needs a snapshot.
    h.run(&[Put("b", HF, FEB)]).await;
    check(&h, &model(&[("b", HF, FEB)]), "after").await;
}
