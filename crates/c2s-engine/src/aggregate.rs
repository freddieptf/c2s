//! The SQL that keeps an aggregate view up to date from a batch of changes.
//!
//! `count` and `sum` are added up from the weights of the changes. The rest
//! need more:
//!
//! - `avg` keeps a hidden sum and count next to its column.
//! - `count_distinct` keeps a table of `(group, value, n)`, where `n` is how
//!   many rows hold that value. Changes add to `n`, and a value whose `n`
//!   reaches 0 is dropped. The count changes by the number of values that
//!   appeared minus the number that vanished.
//! - `min` and `max` keep only the extreme itself. New values are merged into
//!   it. When a removed value equals the stored extreme, the new one is
//!   looked up in an index of the source's rows on the group keys and the
//!   value. Nothing else is kept, at the price of that index.
//!
//! A batch costs work in proportion to its changes.

use super::{names, view_table};
use crate::config::{Aggregate, Function, GroupKey};
use c2s_core::quote_ident;

fn q(name: &str) -> String {
    quote_ident(name)
}

fn tracked(aggregates: &[Aggregate]) -> impl Iterator<Item = &Aggregate> {
    aggregates
        .iter()
        .filter(|a| matches!(a.function, Function::CountDistinct(_)))
}

pub fn extremes(aggregates: &[Aggregate]) -> impl Iterator<Item = &Aggregate> {
    aggregates
        .iter()
        .filter(|a| matches!(a.function, Function::Min(_) | Function::Max(_)))
}

fn candidate_column(aggregate: &Aggregate) -> String {
    q(&format!("_c_{}", aggregate.name))
}

fn hits_table(aggregate: &Aggregate) -> String {
    q(&format!("_hit_{}", aggregate.name))
}

/// `MIN` or `MAX`.
fn extreme_function(aggregate: &Aggregate) -> &'static str {
    match aggregate.function {
        Function::Max(_) => "MAX",
        _ => "MIN",
    }
}

/// The comparison that makes a new value replace the stored one.
fn beats(aggregate: &Aggregate) -> &'static str {
    match aggregate.function {
        Function::Max(_) => ">",
        _ => "<",
    }
}
fn sum_column(aggregate: &Aggregate) -> String {
    q(&format!("_s_{}", aggregate.name))
}

fn count_column(aggregate: &Aggregate) -> String {
    q(&format!("_n_{}", aggregate.name))
}

fn values_table(view: &str, aggregate: &Aggregate) -> String {
    q(&format!("vv_{view}__{}", aggregate.name))
}

fn changes_table(aggregate: &Aggregate) -> String {
    q(&format!("_dk_{}", aggregate.name))
}

/// `left._g0 IS +right.<group 0> AND ...`, for a table that names its group
/// columns `_g0`, `_g1`... and one that uses the group names.
/// `IS` rather than `=`, so that NULL group keys match each other.
///
/// The `+` removes the column's affinity. The tables of values have none, and
/// SQLite converts the side without one to match the other, which would keep
/// it from using the index.
fn same_group(left: &str, right: &str, group_by: &[GroupKey]) -> String {
    group_by
        .iter()
        .enumerate()
        .map(|(i, g)| format!("{left}._g{i} IS +{right}.{}", q(&g.name)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// The same, for two tables that both name their group columns `_g0`...
fn same_slots(left: &str, right: &str, group_by: &[GroupKey]) -> String {
    (0..group_by.len())
        .map(|i| format!("{left}._g{i} IS {right}._g{i}"))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// The same, for two tables that both use the group names.
fn same_names(left: &str, right: &str, group_by: &[GroupKey]) -> String {
    group_by
        .iter()
        .map(|g| format!("{left}.{0} IS {right}.{0}", q(&g.name)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

fn averages(aggregates: &[Aggregate]) -> impl Iterator<Item = &Aggregate> {
    aggregates
        .iter()
        .filter(|a| matches!(a.function, Function::Avg(_)))
}

/// Column definitions a view table needs besides its visible columns.
pub fn hidden_columns(aggregates: &[Aggregate]) -> Vec<String> {
    let sums = averages(aggregates).flat_map(|a| {
        [
            format!("{} REAL NOT NULL DEFAULT 0", sum_column(a)),
            format!("{} INTEGER NOT NULL DEFAULT 0", count_column(a)),
        ]
    });
    ["_rows INTEGER NOT NULL".to_string()]
        .into_iter()
        .chain(sums)
        .collect()
}

/// The names of those columns.
fn hidden_names(aggregates: &[Aggregate]) -> Vec<String> {
    let sums = averages(aggregates).flat_map(|a| [sum_column(a), count_column(a)]);
    ["_rows".to_string()].into_iter().chain(sums).collect()
}

/// Statements that create the tables of values for a view.
pub fn value_tables(view: &str, group_by: &[GroupKey], aggregates: &[Aggregate]) -> Vec<String> {
    let slots: Vec<String> = (0..group_by.len()).map(|i| format!("_g{i}")).collect();
    let mut statements = Vec::new();
    for a in tracked(aggregates) {
        let table = values_table(view, a);
        statements.push(format!(
            "CREATE TABLE IF NOT EXISTS {table} ({}, _v, _n INTEGER NOT NULL)",
            slots.join(", ")
        ));
        // Unique, so that the first value of a group is found by the index.
        statements.push(format!(
            "CREATE UNIQUE INDEX IF NOT EXISTS {} ON {table} ({}, _v)",
            q(&format!("vv_{view}__{}__v", a.name)),
            slots.join(", ")
        ));
    }
    statements
}

/// What an aggregate adds to a group, as a column of `_delta`.
fn delta_columns(aggregate: &Aggregate) -> Vec<String> {
    let name = q(&aggregate.name);
    let filter = aggregate.filter.as_deref().unwrap_or("TRUE");
    let expr = aggregate.function.expr();
    match &aggregate.function {
        Function::Count(_) => vec![format!(
            "COALESCE(SUM(_weight) FILTER (WHERE ({expr}) IS NOT NULL AND ({filter})), 0) AS {name}"
        )],
        Function::Sum(_) => vec![format!(
            "COALESCE(SUM(_weight * ({expr})) FILTER (WHERE {filter}), 0) AS {name}"
        )],
        Function::Avg(_) => vec![
            format!("NULL AS {name}"),
            format!(
                "COALESCE(SUM(_weight * ({expr})) FILTER (WHERE ({filter})), 0) AS {}",
                sum_column(aggregate)
            ),
            format!(
                "COALESCE(SUM(_weight) FILTER (WHERE ({expr}) IS NOT NULL AND ({filter})), 0) AS {}",
                count_column(aggregate)
            ),
        ],
        // Filled from the values of the group once those are up to date.
        Function::CountDistinct(_) => vec![format!("0 AS {name}")],
        Function::Min(_) | Function::Max(_) => vec![
            format!("NULL AS {name}"),
            format!(
                "{}({expr}) FILTER (WHERE _weight > 0 AND ({filter})) AS {}",
                extreme_function(aggregate),
                candidate_column(aggregate)
            ),
        ],
    }
}

/// The columns of a view table that the change of a batch is added to.
fn added_columns(aggregate: &Aggregate) -> Vec<String> {
    match aggregate.function {
        Function::Count(_) | Function::Sum(_) | Function::CountDistinct(_) => {
            vec![q(&aggregate.name)]
        }
        Function::Avg(_) => vec![sum_column(aggregate), count_column(aggregate)],
        Function::Min(_) | Function::Max(_) => vec![],
    }
}

/// The values of an aggregate that `_changes` adds or removes, with how many
/// rows hold each, and how many did before. The columns have no type, like
/// those of the table of values, so that lookups by them can use its index.
fn value_changes(group_by: &[GroupKey], aggregate: &Aggregate) -> Vec<String> {
    let filter = aggregate.filter.as_deref().unwrap_or("TRUE");
    let expr = aggregate.function.expr();
    let slots: Vec<String> = group_by
        .iter()
        .enumerate()
        .map(|(i, g)| format!("({}) AS _g{i}", g.expr))
        .collect();
    let positions: Vec<String> = (1..=group_by.len() + 1).map(|i| i.to_string()).collect();
    let changes = changes_table(aggregate);
    let columns: Vec<String> = (0..group_by.len()).map(|i| format!("_g{i}")).collect();
    vec![
        format!(
            "CREATE TEMP TABLE {changes} ({}, _v, _d, _old)",
            columns.join(", ")
        ),
        format!(
            "INSERT INTO {changes}
             SELECT {}, ({expr}) AS _v, SUM(_weight) AS _d, 0 AS _old FROM _changes
             WHERE ({expr}) IS NOT NULL AND ({filter})
             GROUP BY {} HAVING SUM(_weight) <> 0",
            slots.join(", "),
            positions.join(", ")
        ),
    ]
}

/// Statements that bring the table of values up to date with its changes.
fn update_values(view: &str, group_by: &[GroupKey], aggregate: &Aggregate) -> Vec<String> {
    let values = values_table(view, aggregate);
    let changes = changes_table(aggregate);
    let slots: Vec<String> = (0..group_by.len()).map(|i| format!("_g{i}")).collect();
    let slots = slots.join(", ");
    let same_value = format!("{} AND t._v = d._v", same_slots("t", "d", group_by));
    vec![
        format!(
            "UPDATE {changes} SET _old = COALESCE(
               (SELECT t._n FROM {values} t WHERE {} AND t._v = {changes}._v), 0)",
            same_slots("t", &changes, group_by)
        ),
        format!(
            "UPDATE {values} AS t SET _n = t._n + d._d FROM {changes} d WHERE {same_value}"
        ),
        format!(
            "INSERT INTO {values} ({slots}, _v, _n) SELECT {slots}, _v, _d FROM {changes} WHERE _old = 0"
        ),
        format!(
            "DELETE FROM {values} WHERE rowid IN
             (SELECT t.rowid FROM {changes} d JOIN {values} t ON {same_value} AND t._n = 0)"
        ),
    ]
}

/// The distinct count of each group changes by the values that came minus
/// the values that went.
fn distinct_change(group_by: &[GroupKey], aggregate: &Aggregate) -> String {
    format!(
        "UPDATE _delta SET {name} = COALESCE(
           (SELECT SUM((d._old + d._d > 0) - (d._old > 0)) FROM {changes} d WHERE {same}), 0)",
        name = q(&aggregate.name),
        changes = changes_table(aggregate),
        same = same_group("d", "_delta", group_by)
    )
}

/// An average is its hidden sum over its hidden count.
fn average_column(aggregate: &Aggregate) -> Option<String> {
    if !matches!(aggregate.function, Function::Avg(_)) {
        return None;
    }
    Some(format!(
        "{} = CASE WHEN {n} = 0 THEN NULL ELSE {s} / {n} END",
        q(&aggregate.name),
        s = sum_column(aggregate),
        n = count_column(aggregate)
    ))
}

/// The indexes that let an extreme be read again from its group: for each
/// value that an extreme is taken of, one on the group keys and that value,
/// so that finding it is a look-up and not a read of the whole group. A `min`
/// and a `max` of one value share it, since an index runs both ways. It
/// holds only the rows the aggregate counts, so the query's own `WHERE` is
/// what lets SQLite use it.
pub fn group_indexes(
    view: &str,
    rows: &str,
    group_by: &[GroupKey],
    aggregates: &[Aggregate],
) -> Vec<String> {
    let exprs: Vec<String> = group_by.iter().map(|g| format!("({})", g.expr)).collect();
    let mut made: Vec<(String, Option<&str>)> = Vec::new();
    let mut sql = Vec::new();
    for aggregate in extremes(aggregates) {
        let expr = format!("({})", aggregate.function.expr());
        let filter = aggregate.filter.as_deref();
        if made.iter().any(|(e, f)| *e == expr && *f == filter) {
            continue;
        }
        made.push((expr.clone(), filter));
        let mut columns = exprs.clone();
        columns.push(expr);
        let filter = filter.map_or(String::new(), |f| format!(" WHERE ({f})"));
        sql.push(format!(
            "CREATE INDEX IF NOT EXISTS {} ON {rows} ({}){filter}",
            q(&format!("v_{view}__{}__extreme", aggregate.name)),
            columns.join(", ")
        ));
    }
    sql
}

/// The groups in which a removed row held the stored extreme, which a new
/// value cannot be merged into. Taken before the merge.
fn extreme_hits(table: &str, group_by: &[GroupKey], aggregate: &Aggregate) -> String {
    let filter = aggregate.filter.as_deref().unwrap_or("TRUE");
    let slots: Vec<String> = group_by
        .iter()
        .enumerate()
        .map(|(i, g)| format!("({}) AS _g{i}", g.expr))
        .collect();
    let same: Vec<String> = group_by
        .iter()
        .enumerate()
        .map(|(i, g)| format!("c._g{i} IS v.{}", q(&g.name)))
        .collect();
    format!(
        "CREATE TEMP TABLE {} AS
         SELECT DISTINCT v.rowid AS r FROM
           (SELECT {}, ({}) AS _e FROM _changes WHERE _weight < 0 AND ({filter})) c
           JOIN {table} v ON {} AND c._e = v.{}",
        hits_table(aggregate),
        slots.join(", "),
        aggregate.function.expr(),
        same.join(" AND "),
        q(&aggregate.name)
    )
}

/// The stored extreme, or a new value that beats it.
fn merge_extreme(table: &str, aggregate: &Aggregate) -> String {
    let name = q(&aggregate.name);
    let candidate = format!("d.{}", candidate_column(aggregate));
    format!(
        "{name} = CASE WHEN {candidate} IS NULL THEN {table}.{name}
                       WHEN {table}.{name} IS NULL OR {candidate} {} {table}.{name} THEN {candidate}
                       ELSE {table}.{name} END",
        beats(aggregate)
    )
}

/// One step of keeping an aggregate view up to date: a statement, or an
/// extreme that is read again for the groups that lost it.
pub enum Step {
    Sql(String),
    Reread(Reread),
}

/// An extreme found again from the rows of the source, for the groups it
/// was removed from.
///
/// It is done a group at a time, with the group's values passed in, because
/// only then does SQLite look the extreme up in the index made for it. Left
/// in one statement, with the group taken from the view row, it reads the
/// whole group, which for a big one is most of the table.
pub struct Reread {
    /// Gives the rowid of each view row to read again, then its group values.
    pub hits: String,
    /// Sets the extreme of one row. The parameters are the group values, in
    /// order, and then the rowid.
    pub update: String,
}

fn read_extreme(table: &str, rows: &str, group_by: &[GroupKey], aggregate: &Aggregate) -> Reread {
    let filter = aggregate.filter.as_deref().unwrap_or("TRUE");
    let same: Vec<String> = group_by
        .iter()
        .enumerate()
        .map(|(i, g)| format!("({}) IS ?{}", g.expr, i + 1))
        .collect();
    let groups: Vec<String> = group_by.iter().map(|g| q(&g.name)).collect();
    // MIN and MAX skip NULL, so the rows with one are left out.
    let expr = format!("({})", aggregate.function.expr());
    let order = match aggregate.function {
        Function::Max(_) => " DESC",
        _ => "",
    };
    Reread {
        hits: format!(
            "SELECT rowid, {} FROM {table} WHERE rowid IN (SELECT r FROM {})",
            groups.join(", "),
            hits_table(aggregate)
        ),
        update: format!(
            "UPDATE {table} SET {name} = (SELECT {expr} FROM {rows}
                                           WHERE ({filter}) AND {} AND {expr} IS NOT NULL
                                           ORDER BY {expr}{order} LIMIT 1)
             WHERE rowid = ?{}",
            same.join(" AND "),
            group_by.len() + 1,
            name = q(&aggregate.name)
        ),
    }
}

/// Every statement that folds `_changes` into an aggregate view, in order.
/// It leaves `_vold` and `_vnew` holding the rows of the touched groups
/// before and after, and no other temporary table behind.
pub fn maintain(
    view: &str,
    rows: &str,
    columns: &[&str],
    group_by: &[GroupKey],
    aggregates: &[Aggregate],
) -> Vec<Step> {
    let table = view_table(view);
    let visible = names(columns);
    let qualified = columns
        .iter()
        .map(|c| format!("v.{}", q(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let same = same_names("v", "d", group_by);
    let touched = format!("SELECT v.rowid FROM _delta d JOIN {table} v ON {same}");

    let mut selects: Vec<String> = group_by
        .iter()
        .map(|g| format!("({}) AS {}", g.expr, q(&g.name)))
        .collect();
    selects.extend(aggregates.iter().flat_map(delta_columns));
    selects.push("SUM(_weight) AS _rows".into());
    let positions: Vec<String> = (1..=group_by.len()).map(|i| i.to_string()).collect();

    let totals: Vec<String> = aggregates
        .iter()
        .flat_map(added_columns)
        .chain(["_rows".to_string()])
        .collect();
    let adds: Vec<String> = totals
        .iter()
        .map(|c| format!("{c} = {table}.{c} + d.{c}"))
        .collect();
    let stored = format!("{visible}, {}", hidden_names(aggregates).join(", "));
    let averages: Vec<String> = aggregates.iter().filter_map(average_column).collect();
    let merges: Vec<String> = extremes(aggregates)
        .map(|a| merge_extreme(&table, a))
        .collect();

    let mut sql: Vec<String> = Vec::new();
    sql.extend(tracked(aggregates).flat_map(|a| value_changes(group_by, a)));
    sql.push(format!(
        "CREATE TEMP TABLE _delta AS SELECT {} FROM _changes GROUP BY {}",
        selects.join(", "),
        positions.join(", ")
    ));
    sql.push(format!(
        "CREATE TEMP TABLE _vold AS SELECT {qualified} FROM _delta d JOIN {table} v ON {same}"
    ));
    for a in tracked(aggregates) {
        sql.extend(update_values(view, group_by, a));
    }
    sql.extend(
        tracked(aggregates)
            .filter(|a| matches!(a.function, Function::CountDistinct(_)))
            .map(|a| distinct_change(group_by, a)),
    );
    sql.push(format!(
        "UPDATE {table} SET {} FROM _delta d WHERE {}",
        adds.join(", "),
        same_names(&table, "d", group_by)
    ));
    sql.push(format!(
        "INSERT INTO {table} ({stored}) SELECT {stored} FROM _delta d
         WHERE NOT EXISTS (SELECT 1 FROM {table} v WHERE {same})"
    ));
    // Hits are taken before the merge, which changes what they compare with.
    sql.extend(extremes(aggregates).map(|a| extreme_hits(&table, group_by, a)));
    if !merges.is_empty() {
        sql.push(format!(
            "UPDATE {table} SET {} FROM _delta d WHERE {}",
            merges.join(", "),
            same_names(&table, "d", group_by)
        ));
    }
    // The extremes are read again here, between the statements before and after.
    let before = std::mem::take(&mut sql);
    let rereads: Vec<Step> = extremes(aggregates)
        .map(|a| Step::Reread(read_extreme(&table, rows, group_by, a)))
        .collect();
    if !averages.is_empty() {
        sql.push(format!(
            "UPDATE {table} SET {} WHERE rowid IN ({touched})",
            averages.join(", ")
        ));
    }
    sql.push(format!(
        "DELETE FROM {table} WHERE rowid IN ({touched} AND v._rows = 0)"
    ));
    sql.push(format!(
        "CREATE TEMP TABLE _vnew AS SELECT {qualified} FROM _delta d JOIN {table} v ON {same}"
    ));
    sql.push("DROP TABLE _delta".to_string());
    sql.extend(tracked(aggregates).map(|a| format!("DROP TABLE {}", changes_table(a))));
    sql.extend(extremes(aggregates).map(|a| format!("DROP TABLE {}", hits_table(a))));
    before
        .into_iter()
        .map(Step::Sql)
        .chain(rereads)
        .chain(sql.into_iter().map(Step::Sql))
        .collect()
}
