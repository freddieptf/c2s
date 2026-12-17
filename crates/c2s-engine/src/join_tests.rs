//! Views over a join of two sources, checked against rows computed in Rust.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use c2s_core::DocChange;
use serde_json::json;

use super::*;
use crate::tests::{sorted, MemorySink};
use Value::{Integer, Null, Real, Text};

const ITEM: &str = r#"
      - id: item
        where: "doc->>'type' = 'item'"
        fields:
          - {name: id, expr: "doc->>'_id'", type: text}
          - {name: owner_id, expr: "doc->'data'->>'owner'", type: text}
          - {name: label, expr: "doc->'data'->>'label'", type: text}
          - {name: amount, expr: "doc->'data'->>'amount'", type: integer}"#;
const OWNER: &str = r#"
      - id: owner
        where: "doc->>'type' = 'owner'"
        fields:
          - {name: id, expr: "doc->>'_id'", type: text}
          - {name: name, expr: "doc->>'name'", type: text}
          - {name: region, expr: "doc->>'region'", type: text}"#;

const VIEWS: &str = r#"
views:
  - name: owned
    from: item
    join: {source: owner, on: {owner_id: id}}
    fields: [id, label, owner__name]
    key: [id]
    sinks: [a]
  - name: all_items
    from: item
    join: {source: owner, kind: left, on: {owner_id: id}}
    fields: [id, label, owner__name, owner__region]
    key: [id]
    sinks: [a]
  - name: owner_items
    from: owner
    join: {source: item, kind: left, on: {id: owner_id}}
    fields: [id, name, item__id, item__label]
    key: [id, item__id]
    sinks: [a]
  - name: by_region
    from: item
    join: {source: owner, on: {owner_id: id}}
    sinks: [a]
    group_by:
      - {name: region, expr: owner__region}
    aggregates:
      - {name: items, count: id}
      - {name: total, sum: amount}
  - name: by_region_left
    from: item
    join: {source: owner, kind: left, on: {owner_id: id}}
    sinks: [a]
    group_by:
      - {name: region, expr: "COALESCE(owner__region, 'none')"}
    aggregates:
      - {name: items, count: id}
      - {name: total, sum: amount}
      - {name: owners, count_distinct: owner__name}
      - {name: mean, avg: amount}"#;

fn yaml(state: &str, owners_first: bool, views: &str) -> String {
    let sources = if owners_first {
        format!("{OWNER}{ITEM}")
    } else {
        format!("{ITEM}{OWNER}")
    };
    format!(
        "state: {state:?}
feeds:
  - id: main
    selector: '{{\"selector\": {{\"_id\": {{\"$gt\": null}}}}}}'
    sources:{sources}
sinks:
  - {{id: a, type: sqlite, path: a.db}}
{views}"
    )
}

#[derive(Clone, Copy)]
enum Op {
    Item(&'static str, Option<&'static str>, &'static str, i64),
    Owner(&'static str, &'static str, Option<&'static str>),
    Delete(&'static str),
}
use Op::{Delete, Item, Owner};

type Items = BTreeMap<&'static str, (Option<&'static str>, &'static str, i64)>;
type Owners = BTreeMap<&'static str, (&'static str, Option<&'static str>)>;

/// An item's id, label and amount, with its owner's name and region if it has one.
type Joined = (
    &'static str,
    &'static str,
    i64,
    Option<(&'static str, Option<&'static str>)>,
);

#[derive(Default)]
struct Model {
    items: Items,
    owners: Owners,
}

impl Model {
    fn apply(&mut self, op: Op) {
        match op {
            Item(id, owner, label, amount) => {
                self.items.insert(id, (owner, label, amount));
            }
            Owner(id, name, region) => {
                self.owners.insert(id, (name, region));
            }
            Delete(id) => {
                self.items.remove(id);
                self.owners.remove(id);
            }
        }
    }

    /// Each item with its owner, if it has one.
    fn joined(&self) -> Vec<Joined> {
        self.items
            .iter()
            .map(|(id, (owner, label, amount))| {
                let owner = owner.and_then(|o| self.owners.get(o).copied());
                (*id, *label, *amount, owner)
            })
            .collect()
    }
}

fn text(s: Option<&str>) -> Value {
    s.map_or(Null, |s| Text(s.into()))
}

fn owned(model: &Model) -> Vec<Vec<Value>> {
    let rows = model
        .joined()
        .into_iter()
        .filter_map(|(id, label, _, owner)| {
            owner.map(|(name, _)| vec![text(Some(id)), text(Some(label)), text(Some(name))])
        })
        .collect();
    sorted(rows)
}

fn all_items(model: &Model) -> Vec<Vec<Value>> {
    let rows = model
        .joined()
        .into_iter()
        .map(|(id, label, _, owner)| {
            vec![
                text(Some(id)),
                text(Some(label)),
                text(owner.map(|o| o.0)),
                text(owner.and_then(|o| o.1)),
            ]
        })
        .collect();
    sorted(rows)
}

/// Each owner with each of its items, or with an empty id when it has none.
fn owner_items(model: &Model) -> Vec<Vec<Value>> {
    let mut rows = vec![];
    for (id, (name, _)) in &model.owners {
        let items: Vec<_> = model
            .items
            .iter()
            .filter(|(_, (owner, ..))| owner == &Some(*id))
            .collect();
        if items.is_empty() {
            rows.push(vec![text(Some(id)), text(Some(name)), text(Some("")), Null]);
        }
        for (item, (_, label, _)) in items {
            rows.push(vec![
                text(Some(id)),
                text(Some(name)),
                text(Some(item)),
                text(Some(label)),
            ]);
        }
    }
    sorted(rows)
}

fn by_region(model: &Model) -> Vec<Vec<Value>> {
    let mut groups: BTreeMap<Option<&str>, (i64, i64)> = BTreeMap::new();
    for (_, _, amount, owner) in model.joined() {
        if let Some((_, region)) = owner {
            let group = groups.entry(region).or_default();
            group.0 += 1;
            group.1 += amount;
        }
    }
    sorted(
        groups
            .into_iter()
            .map(|(region, (n, total))| vec![text(region), Integer(n), Real(total as f64)])
            .collect(),
    )
}

fn by_region_left(model: &Model) -> Vec<Vec<Value>> {
    #[derive(Default)]
    struct Group<'a> {
        items: i64,
        total: i64,
        owners: std::collections::BTreeSet<&'a str>,
    }
    let mut groups: BTreeMap<&str, Group> = BTreeMap::new();
    for (_, _, amount, owner) in model.joined() {
        let region = owner.and_then(|o| o.1).unwrap_or("none");
        let group = groups.entry(region).or_default();
        group.items += 1;
        group.total += amount;
        group.owners.extend(owner.map(|o| o.0));
    }
    sorted(
        groups
            .into_iter()
            .map(|(region, g)| {
                vec![
                    text(Some(region)),
                    Integer(g.items),
                    Real(g.total as f64),
                    Integer(g.owners.len() as i64),
                    Real(g.total as f64 / g.items as f64),
                ]
            })
            .collect(),
    )
}

struct Harness {
    engine: Arc<Engine>,
    sink: Arc<MemorySink>,
    batches: u64,
}

impl Harness {
    async fn open(config: Config) -> Self {
        let engine = Engine::open(config).await.unwrap();
        let engine =
            Arc::new(engine.with_retry(Duration::from_millis(5), Duration::from_millis(20)));
        let sink = Arc::new(MemorySink::default());
        engine.prepare_sink("a", &*sink).await.unwrap();
        let batches = engine.batch().await.unwrap();
        Harness {
            engine,
            sink,
            batches,
        }
    }

    async fn new(owners_first: bool) -> Self {
        let yaml = yaml(":memory:", owners_first, VIEWS);
        Self::open(Config::parse(&yaml).unwrap()).await
    }

    async fn push(&mut self, ops: &[Op]) {
        let changes = ops
            .iter()
            .enumerate()
            .map(|(i, op)| {
                let rev = format!("{}-{i}", self.batches + 1);
                let (id, doc) = match *op {
                    Item(id, owner, label, amount) => (
                        id,
                        json!({"_id": id, "_rev": rev, "type": "item",
                               "data": {"owner": owner, "label": label, "amount": amount}}),
                    ),
                    Owner(id, name, region) => (
                        id,
                        json!({"_id": id, "_rev": rev, "type": "owner",
                               "name": name, "region": region}),
                    ),
                    Delete(id) => (id, json!({"_id": id, "_rev": rev, "_deleted": true})),
                };
                DocChange {
                    id: id.into(),
                    rev,
                    deleted: matches!(op, Delete(_)),
                    doc,
                }
            })
            .collect();
        self.batches += 1;
        let batch = Batch {
            seq: format!("{}-s", self.batches),
            changes,
        };
        self.engine.apply_batch("main", &batch).await.unwrap();
    }

    async fn run(&mut self, ops: &[Op]) {
        self.push(ops).await;
        self.engine.deliver("a", &*self.sink).await.unwrap();
    }

    /// The engine's rows and the sink's rows of each view, against the model.
    async fn check(&self, model: &Model, views: &[&str], context: &str) {
        for name in views {
            let expected = expected(name, model);
            let engine = sorted(self.engine.view_rows(name).await.unwrap());
            assert_eq!(engine, expected, "{context}: engine {name}");
            assert_eq!(self.sink.rows(name), expected, "{context}: sink {name}");
        }
    }
}

const ALL: [&str; 5] = [
    "owned",
    "all_items",
    "owner_items",
    "by_region",
    "by_region_left",
];

fn expected(name: &str, model: &Model) -> Vec<Vec<Value>> {
    match name {
        "owned" => owned(model),
        "all_items" => all_items(model),
        "owner_items" => owner_items(model),
        "by_region" => by_region(model),
        "by_region_left" => by_region_left(model),
        other => panic!("{other}"),
    }
}

#[tokio::test]
async fn rows_join_as_either_side_arrives_changes_and_leaves() {
    for owners_first in [false, true] {
        let mut h = Harness::new(owners_first).await;
        let mut model = Model::default();
        let steps: Vec<Vec<Op>> = vec![
            // Items before their owners: only the left join shows them.
            vec![
                Item("i1", Some("o1"), "x", 10),
                Item("i2", Some("o1"), "y", 20),
                Item("i3", None, "z", 5),
            ],
            // The owner arrives and the null-extended rows turn into matches.
            vec![Owner("o1", "Ann", Some("north"))],
            vec![Owner("o2", "Bo", None), Item("i4", Some("o2"), "w", 1)],
            // The owner changes: every item of it follows.
            vec![Owner("o1", "Ann", Some("south"))],
            vec![Owner("o1", "Anne", Some("south"))],
            // An item moves to another owner, then to none, then to a missing one.
            vec![Item("i2", Some("o2"), "y", 20)],
            vec![Item("i2", None, "y", 20)],
            vec![Item("i2", Some("nobody"), "y", 21)],
            // The owner goes, with its items still there, and comes back.
            vec![Delete("o1")],
            vec![Owner("o1", "Ann", Some("north"))],
            // Both sides in one batch, in either order.
            vec![
                Item("i5", Some("o3"), "v", 7),
                Owner("o3", "Cy", Some("north")),
            ],
            vec![
                Owner("o3", "Cy", Some("east")),
                Item("i5", Some("o3"), "v", 8),
            ],
            vec![Delete("i5"), Delete("o3"), Delete("i1")],
            // Everything goes.
            vec![
                Delete("i2"),
                Delete("i3"),
                Delete("i4"),
                Delete("o1"),
                Delete("o2"),
            ],
        ];
        for (n, ops) in steps.iter().enumerate() {
            for op in ops {
                model.apply(*op);
            }
            h.run(ops).await;
            h.check(
                &model,
                &ALL,
                &format!("owners_first {owners_first} step {n}"),
            )
            .await;
        }
    }
}

/// Random changes to both sides, in batches that mix them, with the sink
/// sometimes behind.
#[tokio::test]
async fn joined_views_match_a_reference_model() {
    const ITEMS: [&str; 5] = ["i1", "i2", "i3", "i4", "i5"];
    const OWNERS: [&str; 3] = ["o1", "o2", "o3"];
    for seed in 1..=30u64 {
        let mut state = seed;
        let mut random = move |n: usize| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 33) as usize % n
        };
        let mut h = Harness::new(seed % 2 == 0).await;
        let mut model = Model::default();
        for step in 0..25 {
            let ops: Vec<Op> = (0..1 + random(5))
                .map(|_| match random(8) {
                    0 => Delete([ITEMS[random(5)], OWNERS[random(3)]][random(2)]),
                    1..=4 => Item(
                        ITEMS[random(5)],
                        [Some("o1"), Some("o2"), Some("o3"), Some("none"), None][random(5)],
                        ["x", "y"][random(2)],
                        random(4) as i64 * 10,
                    ),
                    _ => Owner(
                        OWNERS[random(3)],
                        ["Ann", "Bo", "Cy"][random(3)],
                        [Some("north"), Some("south"), None][random(3)],
                    ),
                })
                .collect();
            for op in &ops {
                model.apply(*op);
            }
            h.push(&ops).await;
            let context = format!("seed {seed} step {step}");
            for name in ALL {
                let expected = expected(name, &model);
                let engine = sorted(h.engine.view_rows(name).await.unwrap());
                assert_eq!(engine, expected, "{context}: engine {name}");
            }
            if step % 3 == 0 || step == 24 {
                h.engine.deliver("a", &*h.sink).await.unwrap();
                h.check(&model, &ALL, &context).await;
            }
        }
    }
}

#[tokio::test]
async fn a_join_view_added_later_is_filled_from_the_stored_rows() {
    let state = std::env::temp_dir().join(format!("c2s-join-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&state);
    std::fs::create_dir_all(&state).unwrap();
    let path = state.join("state.sqlite").to_string_lossy().into_owned();

    // Without any view over the join, so that the rows are stored first.
    let plain = "views:
  - {name: stored, from: item, fields: [id], key: [id], sinks: [a]}";
    let mut h = Harness::open(Config::parse(&yaml(&path, false, plain)).unwrap()).await;
    let mut model = Model::default();
    let ops = [
        Item("i1", Some("o1"), "x", 10),
        Item("i2", Some("o2"), "y", 20),
        Item("i3", None, "z", 5),
        Owner("o1", "Ann", Some("north")),
        Delete("i3"),
    ];
    for op in ops {
        model.apply(op);
    }
    h.run(&ops).await;
    drop(h);

    let both = format!("{plain}{}", VIEWS.trim_start_matches("\nviews:"));
    let mut h = Harness::open(Config::parse(&yaml(&path, false, &both)).unwrap()).await;
    h.engine.prepare_sink("a", &*h.sink).await.unwrap();
    h.engine.deliver("a", &*h.sink).await.unwrap();
    h.check(&model, &ALL, "filled").await;

    // And it goes on from there.
    let more = [
        Owner("o2", "Bo", Some("south")),
        Item("i1", Some("o2"), "x", 11),
    ];
    for op in more {
        model.apply(op);
    }
    h.run(&more).await;
    h.check(&model, &ALL, "kept up").await;
    let _ = std::fs::remove_dir_all(&state);
}

#[test]
fn joins_are_checked() {
    let view = |join: &str, rest: &str| {
        format!("views:\n  - name: v\n    from: item\n    join: {join}\n    sinks: [a]\n{rest}")
    };
    let copy = "    fields: [id]\n    key: [id]\n";
    let parse = |views: &str| Config::parse(&yaml(":memory:", false, views));
    let good = "{source: owner, on: {owner_id: id}}";
    assert!(parse(&view(good, copy)).is_ok());

    assert!(parse(&view("{source: nope, on: {owner_id: id}}", copy)).is_err());
    assert!(
        parse(&view("{source: item, on: {id: id}}", copy)).is_err(),
        "itself"
    );
    assert!(
        parse(&view("{source: owner, on: {}}", copy)).is_err(),
        "no fields"
    );
    assert!(parse(&view("{source: owner, on: {nope: id}}", copy)).is_err());
    assert!(parse(&view("{source: owner, on: {owner_id: nope}}", copy)).is_err());
    assert!(
        parse(&view("{source: owner, on: {amount: id}}", copy)).is_err(),
        "types differ"
    );
    assert!(parse(&view(
        "{source: owner, kind: outer, on: {owner_id: id}}",
        copy
    ))
    .is_err());

    // Joining on the right document's id, or on a field that holds it, gives
    // at most one match. Anything else needs a field of the right source in
    // the key to tell the matches apart.
    assert!(parse(&view("{source: owner, on: {owner_id: _id}}", copy)).is_ok());
    let several = "{source: owner, on: {owner_id: region}}";
    assert!(parse(&view(several, copy)).is_err(), "several matches");
    let with_right = "    fields: [id, owner__id]\n    key: [id, owner__id]\n";
    assert!(parse(&view(several, with_right)).is_ok());

    // A left row with no match shows an empty string for a right key column,
    // so that column has to be text.
    let left_several = "{source: owner, kind: left, on: {owner_id: region}}";
    assert!(parse(&view(left_several, with_right)).is_ok());
    let owner_items = |key: &str| {
        format!(
            "views:\n  - name: v\n    from: owner\n    sinks: [a]\n    fields: [id, item__id, item__amount]\n    key: {key}\n    join: {{source: item, kind: left, on: {{id: owner_id}}}}\n"
        )
    };
    assert!(parse(&owner_items("[id, item__id]")).is_ok());
    assert!(
        parse(&owner_items("[id, item__amount]")).is_err(),
        "an integer"
    );

    // min and max need the rows of one source.
    let aggregate = |function: &str| {
        format!(
            "    group_by: [{{name: g, expr: label}}]\n    aggregates: [{{name: x, {function}}}]\n"
        )
    };
    assert!(parse(&view(good, &aggregate("count: id"))).is_ok());
    assert!(parse(&view(good, &aggregate("count_distinct: owner__name"))).is_ok());
    assert!(parse(&view(good, &aggregate("min: amount, type: integer"))).is_err());
    assert!(parse(&view(good, &aggregate("max: amount, type: integer"))).is_err());
}

/// Views over the same join share its indexes.
#[tokio::test]
async fn views_over_one_join_share_its_indexes() {
    let h = Harness::new(false).await;
    let mut rows = h
        .engine
        .conn
        .query(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'j\\_%' ESCAPE '\\'",
            (),
        )
        .await
        .unwrap();
    let mut names = vec![];
    while let Some(row) = rows.next().await.unwrap() {
        names.push(row.get::<String>(0).unwrap());
    }
    names.sort();
    // Five views, two indexes: item.owner_id and owner.id, whichever side reads.
    assert_eq!(names, ["j_item__owner_id", "j_owner__id"]);
}

fn shared_yaml() -> String {
    format!(
        r#"state: ":memory:"
feeds:
  - id: main
    selector: '{{"selector": {{"_id": {{"$gt": null}}}}}}'
    sources:{ITEM}{OWNER}
  - id: second
    like: main
    url_env: SECOND
sinks:
  - {{id: a, type: sqlite, path: a.db}}
views:
  - name: pairs
    from: item
    join: {{source: owner, kind: left, on: {{owner_id: id, feed: feed}}}}
    fields: [id, label, owner__name]
    key: [feed, id]
    sinks: [a]
  - name: by_name
    from: item
    join: {{source: owner, on: {{owner_id: id, feed: feed}}}}
    sinks: [a]
    group_by:
      - {{name: name, expr: owner__name}}
    aggregates:
      - {{name: items, count: id}}
"#
    )
}

fn text_of(s: &str) -> Value {
    Text(s.into())
}

fn change(op: &Op, rev: &str) -> DocChange {
    let (id, doc) = match *op {
        Item(id, owner, label, amount) => (
            id,
            json!({"_id": id, "_rev": rev, "type": "item",
                   "data": {"owner": owner, "label": label, "amount": amount}}),
        ),
        Owner(id, name, region) => (
            id,
            json!({"_id": id, "_rev": rev, "type": "owner", "name": name, "region": region}),
        ),
        Delete(id) => (id, json!({"_id": id, "_rev": rev, "_deleted": true})),
    };
    DocChange {
        id: id.into(),
        rev: rev.into(),
        deleted: matches!(op, Delete(_)),
        doc,
    }
}

/// Two feeds with the same shape fill the same sources, whose ids can repeat.
/// Rows only meet others of their own feed.
#[tokio::test]
async fn feeds_that_share_sources_join_within_each_feed() {
    let mut h = Harness::open(Config::parse(&shared_yaml()).unwrap()).await;
    let mut put = |feed: &'static str, ops: Vec<Op>| {
        h.batches += 1;
        let rev = format!("{}-x", h.batches);
        let batch = Batch {
            seq: format!("{}-s", h.batches),
            changes: ops.iter().map(|op| change(op, &rev)).collect(),
        };
        let engine = h.engine.clone();
        async move { engine.apply_batch(feed, &batch).await.unwrap() }
    };
    // The same ids in both databases, with different owners behind them.
    put(
        "main",
        vec![Item("i1", Some("o1"), "x", 1), Owner("o1", "Ann", None)],
    )
    .await;
    put(
        "second",
        vec![Item("i1", Some("o1"), "y", 2), Owner("o1", "Bo", None)],
    )
    .await;
    h.engine.deliver("a", &*h.sink).await.unwrap();
    let pairs = sorted(vec![
        vec![text_of("main"), text_of("i1"), text_of("x"), text_of("Ann")],
        vec![
            text_of("second"),
            text_of("i1"),
            text_of("y"),
            text_of("Bo"),
        ],
    ]);
    assert_eq!(sorted(h.engine.view_rows("pairs").await.unwrap()), pairs);
    assert_eq!(h.sink.rows("pairs"), pairs);

    // One feed's owner leaves: only its own item is left without one.
    let mut put = |feed: &'static str, ops: Vec<Op>| {
        h.batches += 1;
        let rev = format!("{}-x", h.batches);
        let batch = Batch {
            seq: format!("{}-s", h.batches),
            changes: ops.iter().map(|op| change(op, &rev)).collect(),
        };
        let engine = h.engine.clone();
        async move { engine.apply_batch(feed, &batch).await.unwrap() }
    };
    put("main", vec![Delete("o1")]).await;
    h.engine.deliver("a", &*h.sink).await.unwrap();
    let pairs = sorted(vec![
        vec![text_of("main"), text_of("i1"), text_of("x"), Null],
        vec![
            text_of("second"),
            text_of("i1"),
            text_of("y"),
            text_of("Bo"),
        ],
    ]);
    assert_eq!(h.sink.rows("pairs"), pairs);
    assert_eq!(
        h.sink.rows("by_name"),
        vec![vec![text_of("Bo"), Integer(1)]]
    );
}

#[test]
fn shared_sources_are_joined_with_their_feed() {
    // Without `feed: feed`, ids that repeat between feeds would meet.
    let without = shared_yaml().replace("on: {owner_id: id, feed: feed}", "on: {owner_id: id}");
    assert!(Config::parse(&without).is_err());
    // A shared source cannot be joined to one that is not.
    let mixed = shared_yaml().replace(
        "on: {owner_id: id, feed: feed}",
        "on: {owner_id: id, feed: id}",
    );
    assert!(Config::parse(&mixed).is_err());
}

/// A mistake in a view over a join is found at startup, from either side.
#[tokio::test]
async fn a_join_view_that_cannot_run_is_refused_at_startup() {
    let broken = |view: &str| {
        let views = format!("\nviews:\n{view}");
        yaml(":memory:", false, &views)
    };
    let copy = r#"  - name: typo
    from: item
    join: {source: owner, on: {owner_id: id}}
    fields: [id, owner__name]
    key: [id]
    sinks: [a]"#;
    assert!(Engine::open(Config::parse(&broken(copy)).unwrap())
        .await
        .is_ok());

    let aggregate = r#"  - name: typo
    from: item
    join: {source: owner, on: {owner_id: id}}
    sinks: [a]
    group_by:
      - {name: region, expr: owner__regoin}
    aggregates:
      - {name: items, count: id}"#;
    let error = Engine::open(Config::parse(&broken(aggregate)).unwrap()).await;
    let message = error.err().expect("refused").to_string();
    assert!(
        message.contains("view typo") && message.contains("regoin"),
        "{message}"
    );

    let left = aggregate.replace("{source: owner,", "{source: owner, kind: left,");
    assert!(Engine::open(Config::parse(&broken(&left)).unwrap())
        .await
        .is_err());
}
