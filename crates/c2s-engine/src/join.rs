//! The SQL that turns the changes of one side of a join into changes of the
//! joined rows, which a view then folds in like any other.
//!
//! A join of two stored tables changes by `ΔL ⋈ R` when the left rows change
//! and by `L ⋈ ΔR` when the right ones do. The sources of a batch are applied
//! one after the other, each against the other side as it stands then, so the
//! two add up to the change of the whole join even when both move in a batch.
//!
//! For a left join, a left row with no match is a joined row of its own, with
//! NULL for the right fields. When the right side changes, it appears for a
//! left row that lost its last match and goes away for one that found its
//! first.
//!
//! Each statement reads the changes of the source as `_side` and leaves the
//! joined ones as `_changes`, with the columns of the view's input.

use super::feed_table;
use crate::config::{Join, JoinKind, Source};
use c2s_core::quote_ident;

fn q(name: &str) -> String {
    quote_ident(name)
}

/// `a.<left field> = b.<right field> AND ...`
fn matches(join: &Join, left: &str, right: &str) -> String {
    join.on
        .iter()
        .map(|(l, r)| format!("{left}.{} = {right}.{}", q(l), q(r)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

fn left_columns(left: &Source, alias: &str) -> String {
    left.fields
        .iter()
        .map(|f| format!("{alias}.{}", q(&f.name)))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The right fields under the names they have in the joined row.
fn right_columns(right: &Source, join: &Join, alias: &str) -> String {
    right
        .fields
        .iter()
        .map(|f| format!("{alias}.{} AS {}", q(&f.name), q(&join.field_name(&f.name))))
        .collect::<Vec<_>>()
        .join(", ")
}

fn missing_columns(right: &Source) -> String {
    vec!["NULL"; right.fields.len()].join(", ")
}

/// Indexes that let one side be looked up by the other's changes.
pub fn indexes(view: &str, left: &Source, right: &Source, join: &Join) -> Vec<String> {
    let index = |side: &str, source: &Source, fields: Vec<&String>| {
        format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} ({})",
            q(&format!("j_{view}__{side}")),
            feed_table(&source.id),
            fields.iter().map(|f| q(f)).collect::<Vec<_>>().join(", ")
        )
    };
    vec![
        index("left", left, join.on.iter().map(|(l, _)| l).collect()),
        index("right", right, join.on.iter().map(|(_, r)| r).collect()),
    ]
}

/// The joined rows that the changes of the left source make or unmake.
pub fn from_left(left: &Source, right: &Source, join: &Join) -> Vec<String> {
    let rows = feed_table(&right.id);
    let found = matches(join, "s", "r");
    let columns = left_columns(left, "s");
    let mut select = format!(
        "SELECT s._weight, s._id, {columns}, {} FROM _side s JOIN {rows} r ON {found}",
        right_columns(right, join, "r")
    );
    if join.kind == JoinKind::Left {
        select += &format!(
            " UNION ALL SELECT s._weight, s._id, {columns}, {} FROM _side s
              WHERE NOT EXISTS (SELECT 1 FROM {rows} r WHERE {found})",
            missing_columns(right)
        );
    }
    vec![format!("CREATE TEMP TABLE _changes AS {select}")]
}

/// The joined rows that the changes of the right source make or unmake.
pub fn from_right(left: &Source, right: &Source, join: &Join) -> Vec<String> {
    let rows = feed_table(&left.id);
    let found = matches(join, "l", "s");
    let columns = left_columns(left, "l");
    let mut sql = vec![format!(
        "CREATE TEMP TABLE _changes AS
         SELECT s._weight, l._id, {columns}, {} FROM _side s JOIN {rows} l ON {found}",
        right_columns(right, join, "s")
    )];
    if join.kind == JoinKind::Left {
        // `_n` is how many right rows a left row has now, `_d` how many more
        // than before. It had none before when they are the same.
        let (counted, inner) = (feed_table(&right.id), matches(join, "l", "r"));
        sql.push(format!(
            "INSERT INTO _changes
             SELECT (x._n = 0) - (x._n - x._d = 0), l._id, {columns}, {}
             FROM (SELECT l._id AS _lid, SUM(s._weight) AS _d,
                          (SELECT COUNT(*) FROM {counted} r WHERE {inner}) AS _n
                   FROM _side s JOIN {rows} l ON {found} GROUP BY l._id) x
             JOIN {rows} l ON l._id = x._lid
             WHERE (x._n = 0) <> (x._n - x._d = 0)",
            missing_columns(right)
        ));
    }
    sql
}

/// Every joined row there is, for a view that is added once rows are stored.
pub fn all_rows(left: &Source, right: &Source, join: &Join) -> Vec<String> {
    let (lefts, rights) = (feed_table(&left.id), feed_table(&right.id));
    let found = matches(join, "l", "r");
    let columns = left_columns(left, "l");
    let mut select = format!(
        "SELECT 1 AS _weight, l._id, {columns}, {} FROM {lefts} l JOIN {rights} r ON {found}",
        right_columns(right, join, "r")
    );
    if join.kind == JoinKind::Left {
        select += &format!(
            " UNION ALL SELECT 1, l._id, {columns}, {} FROM {lefts} l
              WHERE NOT EXISTS (SELECT 1 FROM {rights} r WHERE {found})",
            missing_columns(right)
        );
    }
    vec![format!("CREATE TEMP TABLE _changes AS {select}")]
}
