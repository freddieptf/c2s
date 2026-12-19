//! Tests every [`Sink`] has to pass. A sink crate implements [`Inspect`] for its
//! test harness and calls `c2s_core::sink_contract_tests!`.

use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;

use crate::{Change, Column, ColumnType, Sink, SinkError, Value, ViewSchema};
use ColumnType as T;
use Value::*;

/// Read access to what a sink stored, for tests.
#[async_trait]
pub trait Inspect: Sink {
    /// Every row of the view's table, in schema column order. Booleans as
    /// `Boolean`, timestamps as text in the form `YYYY-MM-DD HH:MM:SS`.
    async fn rows(&self, schema: &ViewSchema) -> Vec<Vec<Value>>;
}

/// Runs the whole contract. `$make` returns a closure producing
/// `Option<sink>`, where `None` skips the tests (no database available).
#[macro_export]
macro_rules! sink_contract_tests {
    ($make:expr) => {
        $crate::sink_contract_tests!(@each $make;
            position_starts_at_zero,
            prepare_is_repeatable,
            prepare_rejects_another_layout,
            prepare_adds_new_columns,
            inserts_rows,
            update_replaces_the_row,
            delete_removes_the_row,
            changing_the_key_moves_the_row,
            composite_keys,
            repeated_batch_is_ignored,
            older_batch_is_ignored,
            batches_may_skip,
            empty_batch_records_position,
            failed_batch_applies_nothing,
            null_keys,
            nulls_in_other_columns,
            all_types_round_trip,
            compatible_values_are_converted,
            views_have_separate_positions,
            duplicate_inserts_keep_the_last,
            large_batch,
            parts_leave_the_position_alone,
            failed_part_applies_nothing,
        );
    };
    (@each $make:expr; $($name:ident,)*) => {
        $(
            #[tokio::test]
            async fn $name() {
                let make = $make;
                match make().await {
                    Some(sink) => $crate::contract::$name(&sink).await,
                    None => eprintln!("skipped: no database available"),
                }
            }
        )*
    };
}

fn unique(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "{prefix}_{:x}_{}",
        nanos & 0xffff_ffff_ffff,
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

fn column(name: &str, ty: ColumnType) -> Column {
    Column {
        name: name.into(),
        ty,
    }
}

/// id, qty, price, active, seen
fn items(view: &str, key: &[&str]) -> ViewSchema {
    ViewSchema {
        name: view.into(),
        columns: vec![
            column("id", T::Text),
            column("qty", T::Integer),
            column("price", T::Real),
            column("active", T::Boolean),
            column("seen", T::Timestamp),
        ],
        key: key.iter().map(|k| k.to_string()).collect(),
    }
}

fn item(id: &str, qty: i64) -> Vec<Value> {
    vec![
        Text(id.into()),
        Integer(qty),
        Real(qty as f64 * 1.5),
        Boolean(qty % 2 == 0),
        Text("2026-01-10 08:30:00".into()),
    ]
}

fn insert(id: &str, qty: i64) -> Change {
    Change::Insert(item(id, qty))
}

fn delete(id: &str, qty: i64) -> Change {
    Change::Delete(item(id, qty))
}

async fn rows_of<S: Inspect>(sink: &S, schema: &ViewSchema) -> Vec<Vec<Value>> {
    let mut rows = sink.rows(schema).await;
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

async fn expect<S: Inspect>(sink: &S, schema: &ViewSchema, mut expected: Vec<Vec<Value>>) {
    expected.sort_by_key(|row| format!("{row:?}"));
    assert_eq!(rows_of(sink, schema).await, expected);
}

pub async fn position_starts_at_zero<S: Inspect>(sink: &S) {
    let schema = items(&unique("position"), &["id"]);
    assert_eq!(sink.position(&schema.name).await.unwrap(), 0);
    sink.prepare(&schema).await.unwrap();
    assert_eq!(sink.position(&schema.name).await.unwrap(), 0);
}

pub async fn prepare_is_repeatable<S: Inspect>(sink: &S) {
    let schema = items(&unique("repeat"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1)]).await.unwrap();
    sink.prepare(&schema).await.unwrap();
    expect(sink, &schema, vec![item("a", 1)]).await;
}

pub async fn prepare_rejects_another_layout<S: Inspect>(sink: &S) {
    let schema = items(&unique("layout"), &["id"]);
    sink.prepare(&schema).await.unwrap();

    let mut fewer = schema.clone();
    fewer.columns.pop();
    assert!(matches!(
        sink.prepare(&fewer).await,
        Err(SinkError::Layout(_))
    ));

    let mut retyped = schema.clone();
    retyped.columns[1].ty = T::Text;
    assert!(matches!(
        sink.prepare(&retyped).await,
        Err(SinkError::Layout(_))
    ));
}

pub async fn prepare_adds_new_columns<S: Inspect>(sink: &S) {
    let schema = items(&unique("grow"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1)]).await.unwrap();

    let mut wider = schema.clone();
    wider.columns.push(column("more", T::Text));
    sink.prepare(&wider).await.unwrap();
    sink.prepare(&wider).await.unwrap();
    let mut old = item("a", 1);
    old.push(Value::Null);
    expect(sink, &wider, vec![old.clone()]).await;

    let mut new = item("b", 2);
    new.push(Value::Text("x".into()));
    sink.apply(&wider, 2, &[Change::Insert(new.clone())])
        .await
        .unwrap();
    expect(sink, &wider, vec![old, new]).await;
}

pub async fn inserts_rows<S: Inspect>(sink: &S) {
    let schema = items(&unique("insert"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1), insert("b", 2)])
        .await
        .unwrap();
    expect(sink, &schema, vec![item("a", 1), item("b", 2)]).await;
    assert_eq!(sink.position(&schema.name).await.unwrap(), 1);
}

pub async fn update_replaces_the_row<S: Inspect>(sink: &S) {
    let schema = items(&unique("update"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1), insert("b", 1)])
        .await
        .unwrap();
    // The new version may come before the old one.
    sink.apply(&schema, 2, &[insert("a", 2), delete("a", 1)])
        .await
        .unwrap();
    expect(sink, &schema, vec![item("a", 2), item("b", 1)]).await;
}

pub async fn delete_removes_the_row<S: Inspect>(sink: &S) {
    let schema = items(&unique("delete"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1), insert("b", 1)])
        .await
        .unwrap();
    sink.apply(&schema, 2, &[delete("a", 1)]).await.unwrap();
    expect(sink, &schema, vec![item("b", 1)]).await;
}

pub async fn changing_the_key_moves_the_row<S: Inspect>(sink: &S) {
    let schema = items(&unique("move"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1)]).await.unwrap();
    sink.apply(&schema, 2, &[delete("a", 1), insert("b", 1)])
        .await
        .unwrap();
    expect(sink, &schema, vec![item("b", 1)]).await;
}

pub async fn composite_keys<S: Inspect>(sink: &S) {
    let schema = items(&unique("composite"), &["id", "qty"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1), insert("a", 2)])
        .await
        .unwrap();
    expect(sink, &schema, vec![item("a", 1), item("a", 2)]).await;
    sink.apply(&schema, 2, &[delete("a", 1), insert("a", 3)])
        .await
        .unwrap();
    expect(sink, &schema, vec![item("a", 2), item("a", 3)]).await;
}

pub async fn repeated_batch_is_ignored<S: Inspect>(sink: &S) {
    let schema = items(&unique("repeated"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1)]).await.unwrap();
    sink.apply(&schema, 1, &[insert("b", 1), delete("a", 1)])
        .await
        .unwrap();
    expect(sink, &schema, vec![item("a", 1)]).await;
    assert_eq!(sink.position(&schema.name).await.unwrap(), 1);
}

pub async fn older_batch_is_ignored<S: Inspect>(sink: &S) {
    let schema = items(&unique("older"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 5, &[insert("a", 1)]).await.unwrap();
    sink.apply(&schema, 3, &[insert("b", 1)]).await.unwrap();
    expect(sink, &schema, vec![item("a", 1)]).await;
    assert_eq!(sink.position(&schema.name).await.unwrap(), 5);
}

pub async fn batches_may_skip<S: Inspect>(sink: &S) {
    let schema = items(&unique("skip"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1)]).await.unwrap();
    sink.apply(&schema, 7, &[insert("b", 1)]).await.unwrap();
    expect(sink, &schema, vec![item("a", 1), item("b", 1)]).await;
    assert_eq!(sink.position(&schema.name).await.unwrap(), 7);
}

pub async fn empty_batch_records_position<S: Inspect>(sink: &S) {
    let schema = items(&unique("empty"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1)]).await.unwrap();
    sink.apply(&schema, 4, &[]).await.unwrap();
    expect(sink, &schema, vec![item("a", 1)]).await;
    assert_eq!(sink.position(&schema.name).await.unwrap(), 4);
}

pub async fn failed_batch_applies_nothing<S: Inspect>(sink: &S) {
    let schema = items(&unique("failed"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1)]).await.unwrap();

    let mut bad = item("c", 1);
    bad[1] = Text("many".into());
    let batch = [delete("a", 1), insert("b", 1), Change::Insert(bad)];
    assert!(matches!(
        sink.apply(&schema, 2, &batch).await,
        Err(SinkError::Data(_))
    ));
    expect(sink, &schema, vec![item("a", 1)]).await;
    assert_eq!(sink.position(&schema.name).await.unwrap(), 1);

    // After the bad row is fixed, the same batch number goes through.
    sink.apply(&schema, 2, &[delete("a", 1), insert("b", 1)])
        .await
        .unwrap();
    expect(sink, &schema, vec![item("b", 1)]).await;
}

pub async fn null_keys<S: Inspect>(sink: &S) {
    let schema = items(&unique("nullkey"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    let with_null_id = |qty: i64| {
        let mut row = item("x", qty);
        row[0] = Null;
        row
    };
    sink.apply(&schema, 1, &[Change::Insert(with_null_id(1))])
        .await
        .unwrap();
    expect(sink, &schema, vec![with_null_id(1)]).await;

    let batch = [
        Change::Delete(with_null_id(1)),
        Change::Insert(with_null_id(2)),
    ];
    sink.apply(&schema, 2, &batch).await.unwrap();
    expect(sink, &schema, vec![with_null_id(2)]).await;

    sink.apply(&schema, 3, &[Change::Delete(with_null_id(2))])
        .await
        .unwrap();
    expect(sink, &schema, vec![]).await;
}

pub async fn nulls_in_other_columns<S: Inspect>(sink: &S) {
    let schema = items(&unique("nulls"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    let row = vec![Text("a".into()), Null, Null, Null, Null];
    sink.apply(&schema, 1, &[Change::Insert(row.clone())])
        .await
        .unwrap();
    expect(sink, &schema, vec![row]).await;
}

pub async fn all_types_round_trip<S: Inspect>(sink: &S) {
    let schema = items(&unique("types"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    let row = vec![
        Text("o'neil \"quoted\" ü \u{1F600}".into()),
        Integer(i64::MAX),
        Real(-0.125),
        Boolean(false),
        Text("2026-12-31 23:59:59".into()),
    ];
    sink.apply(&schema, 1, &[Change::Insert(row.clone())])
        .await
        .unwrap();
    expect(sink, &schema, vec![row]).await;
}

pub async fn compatible_values_are_converted<S: Inspect>(sink: &S) {
    let schema = items(&unique("convert"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    let row = vec![
        Integer(7),
        Text("42".into()),
        Integer(2),
        Integer(1),
        Text("2026-01-10T08:30:00Z".into()),
    ];
    sink.apply(&schema, 1, &[Change::Insert(row)])
        .await
        .unwrap();
    let expected = vec![
        Text("7".into()),
        Integer(42),
        Real(2.0),
        Boolean(true),
        Text("2026-01-10 08:30:00".into()),
    ];
    expect(sink, &schema, vec![expected]).await;
}

pub async fn views_have_separate_positions<S: Inspect>(sink: &S) {
    let first = items(&unique("first"), &["id"]);
    let second = items(&unique("second"), &["id"]);
    sink.prepare(&first).await.unwrap();
    sink.prepare(&second).await.unwrap();
    sink.apply(&first, 4, &[insert("a", 1)]).await.unwrap();
    sink.apply(&second, 2, &[insert("b", 1)]).await.unwrap();
    assert_eq!(sink.position(&first.name).await.unwrap(), 4);
    assert_eq!(sink.position(&second.name).await.unwrap(), 2);
    expect(sink, &first, vec![item("a", 1)]).await;
    expect(sink, &second, vec![item("b", 1)]).await;
}

pub async fn duplicate_inserts_keep_the_last<S: Inspect>(sink: &S) {
    let schema = items(&unique("duplicates"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    let batch = [insert("a", 1), insert("a", 2)];
    sink.apply(&schema, 1, &batch).await.unwrap();
    expect(sink, &schema, vec![item("a", 2)]).await;
}

pub async fn large_batch<S: Inspect>(sink: &S) {
    let schema = items(&unique("large"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    let rows: Vec<Change> = (0..3000).map(|i| insert(&format!("id{i}"), i)).collect();
    sink.apply(&schema, 1, &rows).await.unwrap();
    assert_eq!(sink.rows(&schema).await.len(), 3000);

    let changed: Vec<Change> = (0..3000)
        .flat_map(|i| {
            [
                delete(&format!("id{i}"), i),
                insert(&format!("id{i}"), i + 1),
            ]
        })
        .collect();
    sink.apply(&schema, 2, &changed).await.unwrap();
    let rows = sink.rows(&schema).await;
    assert_eq!(rows.len(), 3000);
    assert!(rows.contains(&item("id0", 1)));
}

/// A snapshot is sent in parts, and the position is recorded after them. A
/// part writes its rows without touching the position, and one that is sent
/// again, as after a snapshot that was cut short, does no harm.
pub async fn parts_leave_the_position_alone<S: Inspect>(sink: &S) {
    let schema = items(&unique("parts"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 2, &[insert("a", 1)]).await.unwrap();
    sink.apply_part(&schema, &[insert("b", 1), insert("a", 5)])
        .await
        .unwrap();
    assert_eq!(sink.position(&schema.name).await.unwrap(), 2);
    expect(sink, &schema, vec![item("a", 5), item("b", 1)]).await;
    // The same part again, then another, then the position.
    sink.apply_part(&schema, &[insert("b", 1), insert("a", 5)])
        .await
        .unwrap();
    sink.apply_part(&schema, &[insert("c", 1)]).await.unwrap();
    assert_eq!(sink.position(&schema.name).await.unwrap(), 2);
    sink.apply(&schema, 9, &[]).await.unwrap();
    assert_eq!(sink.position(&schema.name).await.unwrap(), 9);
    expect(
        sink,
        &schema,
        vec![item("a", 5), item("b", 1), item("c", 1)],
    )
    .await;
    // A part at a position the sink is already past is still written: it
    // has no number to compare.
    sink.apply_part(&schema, &[insert("d", 1)]).await.unwrap();
    assert_eq!(sink.position(&schema.name).await.unwrap(), 9);
}

pub async fn failed_part_applies_nothing<S: Inspect>(sink: &S) {
    let schema = items(&unique("badpart"), &["id"]);
    sink.prepare(&schema).await.unwrap();
    sink.apply(&schema, 1, &[insert("a", 1)]).await.unwrap();
    let mut bad = item("c", 1);
    bad[1] = Text("many".into());
    let part = [insert("b", 1), Change::Insert(bad)];
    assert!(matches!(
        sink.apply_part(&schema, &part).await,
        Err(SinkError::Data(_))
    ));
    expect(sink, &schema, vec![item("a", 1)]).await;
    assert_eq!(sink.position(&schema.name).await.unwrap(), 1);
}
