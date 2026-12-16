# c2s

Keeps SQL tables up to date from a CouchDB `_changes` feed, incrementally.

```
CouchDB _changes ─▶ source ─▶ engine ─▶ outbox ─▶ sinks (SQLite, Postgres)
                              (one SQLite transaction per batch)
```

## Run

```
CONN_STR=https://user:pass@couch.example/db PG_URL=postgres://... c2s [stream.yml] [--reprocess <feed>]...
```

Credentials are sent as basic auth and never logged. Keep passwords out of `stream.yml`; a Postgres sink reads its URL from the variable named by `url_env`.

## Config

Copy `stream.example.yml` to `stream.yml` (ignored by git) and edit it. Unknown keys are rejected. Names of feeds, sinks, views, fields and columns use letters, digits and `_`, start with a letter, and are unique.

**Top level**

| Key | Meaning |
|---|---|
| `state` | Path of the engine's own SQLite file. Default `c2s-state.sqlite`. |
| `sinks` | Output sinks. |
| `feeds` | What to read from CouchDB. |
| `views` | Tables to maintain. |

**`sinks[]`**

| Key | Meaning |
|---|---|
| `id` | Name used by `views[].sinks`. |
| `type` | `sqlite` or `postgres`. |
| `path` | `sqlite` only. File to write. |
| `url_env` | `postgres` only. Name of the environment variable holding the connection URL. |
| `schema` | `postgres` only. Default `public`. |

**`feeds[]`** — one stream of changes from one CouchDB database

| Key | Meaning |
|---|---|
| `id` | Feed name. Its position in the stream is stored under this name. |
| `selector` | JSON body of the `_changes` request, `{"selector": {...}}`. c2s adds `{"_deleted": true}` as an alternative, because a deleted document keeps no fields for a selector to match. |
| `url_env` | Name of the environment variable holding the CouchDB address. Default `CONN_STR`. |
| `batch_size` | Changes asked of CouchDB at a time, 1 to 50000. Default 1000. Larger batches mean fewer round trips and more memory. A `like` feed takes its original's value unless it sets its own. |
| `sources[]` | The types of documents the feed carries. |
| `fields[]` | Shorthand for a single source named like the feed, with no `where`. Give `fields` or `sources`, not both. |
| `like` | Name of another feed. See *Several feeds with the same shape*. |

**`feeds[].sources[]`** — one type of document, kept as one row each

| Key | Meaning |
|---|---|
| `id` | Source name. Unique across all feeds. Views read from it. |
| `where` | Optional SQLite condition over `doc`, such as `doc->>'type' = 'item'`. Documents that do not match are not kept. A document whose type changes moves from one source to another. |
| `fields[]` | Columns stored for each document. |

One feed with many sources makes one request stream to CouchDB, however many types it carries. Use one selector broad enough for all of them, such as `{"selector": {"_id": {"$gt": null}}}`, and one source per type. Every source tests every document in a batch, so the cost grows with the number of sources.

**`sources[].fields[]`**

| Key | Meaning |
|---|---|
| `name` | Column name. |
| `expr` | SQLite expression over `doc`, the document JSON. For example `doc->'data'->>'owner_id'`. |
| `type` | `text`, `integer`, `real`, `boolean` or `timestamp`. |

Timestamps are read as `YYYY-MM-DD`, with an optional time (`HH:MM[:SS[.fff]]`, after a space or `T`) and an optional trailing `Z`. Other zone offsets are refused. Sinks store them as `YYYY-MM-DD HH:MM:SS[.fff]`.

### Several feeds with the same shape

When the same types of documents live in several databases, such as one per deployment, declare the first feed in full and the others with `like`:

```yaml
feeds:
  - id: primary
    url_env: PRIMARY_CONN_STR
    selector: '{"selector": {"_id": {"$gt": null}}}'
    sources: [...]
  - id: secondary
    url_env: SECONDARY_CONN_STR
    like: primary # same selector and sources, its own address and position
```

A feed that is `like` another has nothing but `id`, `like` and `url_env`. The two fill the same sources, so one set of views covers both. Because the same `_id` can exist in both databases, every row of such a source has a text column `feed` with the feed's id, and rows are keyed by feed and id:

- Copy views need `feed` in their `key`. It is added to their columns when `fields` leaves it out.
- Aggregates add up across feeds. To count per feed, group by it: `{name: feed, expr: feed}`.
- `feed` is reserved as a field name in a source that several feeds fill.

**`views[]`** (all views)

| Key | Meaning |
|---|---|
| `name` | View and table name. |
| `from` | Source id. With a `join`, the left source. |
| `join` | Optional. Joins another source to `from`. See *Joins*. |
| `sinks` | Sink ids that receive the view. Default all. An empty list keeps the view only in the state file. |

A view is a copy or an aggregate.

*Copy: one row per document*

| Key | Meaning |
|---|---|
| `key` | Required. Columns that identify a row, such as `[id]`. |
| `fields` | Columns to include, from the source's fields. Default all. |

*Aggregate: one row per group*

| Key | Meaning |
|---|---|
| `group_by[]` | Required. `name`, `expr` (SQLite expression over the source's field names), and optional `type` (default `text`). |
| `aggregates[]` | Required. See below. |

### Joins

`join` puts each row of `from` next to the row of another source that has the same values in some fields. It works for copy and aggregate views.

| Key | Meaning |
|---|---|
| `source` | The right source. Not the same as `from`. |
| `on` | Required. Pairs of `left field: right field` that must be equal. They must have the same type. A NULL never matches. `_id` stands for the document's own id. |
| `kind` | `inner` (default) keeps only rows that have a match. `left` keeps every left row, with NULL for the right source's fields when nothing matches. |

In the view, the left source's fields keep their names and the right source's are named `<source>__<field>`, for instance `owner__name`. Use these names in `fields`, `key`, and in the expressions of `group_by` and aggregates.

```yaml
- name: item_owner
  from: item
  join: { source: owner, kind: left, on: { owner_id: id } }
  fields: [id, label, owner__name]
  key: [id]
```

The two sources can come from the same feed or from different ones. A change on either side updates the view: renaming an owner updates every row of its items, and an item that is pointed at another owner moves. With a `left` join, a row switches between matched and unmatched as owners come and go.

- A copy view's `key` has to identify one row of the join. Joining on the right source's `_id` (or on a field defined as `doc->>'_id'`) gives at most one match per left row, so the left source's key is enough. For any other join, `key` has to include a field of the right source, such as `owner__id`, and c2s refuses the config if it does not.
- With a `left` join, a left row that has no match shows an empty string in a key column from the right source, since a key cannot be NULL. Such a column has to be text, and a matched row must not have NULL there.
- Sources filled by several feeds (`like`) can be joined to each other, with `feed: feed` in `on`, so that rows only meet others of their own feed. The view's key then includes `feed` as usual. A shared source cannot be joined to one that is not.
- `min` and `max` are not supported over a join. `count`, `sum`, `avg` and `count_distinct` are.
- One join per view, between two sources. Joining three or more is not supported.
- Each side is kept indexed on its join fields, which uses some extra space in the state file. Views that join the same fields share those indexes.
- Adding a join view to existing state fills it from the stored rows.

**`aggregates[]`**

| Key | Meaning |
|---|---|
| `name` | Column name. |
| `count` | Expression. Counts documents where it is not NULL. |
| `sum` | Expression. Sums it over documents. |
| `avg` | Expression. Average over documents where it is not NULL. |
| `min` | Expression. Smallest value. Needs a `type`. |
| `max` | Expression. Largest value. Needs a `type`. |
| `count_distinct` | Expression. Number of different values, not counting NULL. |
| `where` | Optional condition. Only matching documents count. |
| `type` | Default `integer` for `count` and `count_distinct`, `real` for `sum` and `avg`. `min` and `max` have the type of the column they read, so it has to be given. |

Give each aggregate exactly one of the six functions. Groups with no documents left are removed.

`count` and `sum` are kept by adding up each batch's changes. The others keep a little state of their own, also updated from the changes only:

- `avg` keeps a sum and a count next to the column.
- `min` and `max` keep only the extreme. A new value is merged into it. When a removed document held the stored extreme, that group is read again from the stored rows of the source, through an index on the group keys. The group expressions must give the same result every time they are evaluated.
- `count_distinct` keeps a table of every distinct value in each group, with how many documents hold it, because a value can only be dropped once nobody holds it. On a column that differs in every document that is about one row per document.

## Changing the config

The state file is built from the config, and most changes can be made later:

| Change | What happens |
|---|---|
| A new view | It is filled from the rows already stored, and its sinks start from a snapshot. |
| A view's `sinks` | Applied. |
| A copy view gets more columns, by a new field in its source or a longer `fields` list | The columns are added at the end of the view's table and of the sinks' tables, and filled. |
| A new source in a feed that was already read | Its table is created and the feed is read again from the start to fill it. |
| A new field in a source, or a changed `expr` or `where` | The feeds of the source are read again. Rows that changed are corrected, and the views and sinks receive only the difference. |
| A second feed (`like`) for a source | Its table gets the `feed` column. The rows stored so far belong to the feed that was read, and the new feed is read from the start. |

Reading a feed again starts from its first change at the next start, and the log says so. Documents that did not change cost no work, so the views are not rebuilt and nothing is sent to the sinks for them. It still reads the whole database. `--reprocess <feed>` does the same without any change to the config, for instance to pick up documents lost to an outage.

These are refused at startup, with a message saying why:

- Any other change to a view's own definition (a column taken out of `fields`, or a change to `key`, `group_by`, `aggregates` or `join`). Add a new view under another name instead.
- A new type for a field, since the rows stored for it cannot follow.
- Taking a feed out of a source, or going back from several feeds to one.

To start over, delete the state file and the sinks' tables. A document that was purged from CouchDB, not deleted, is only dropped that way: no change tells c2s it is gone.

## Crates

| Crate | Role |
|---|---|
| `c2s-core` | `Sink` trait, row and change types, shared sink contract tests |
| `c2s-source` | CouchDB changes reader with read-ahead and retry |
| `c2s-engine` | config, per-batch transaction, views, outbox, delivery |
| `c2s-sink-sqlite`, `c2s-sink-postgres` | output sinks |
| `c2s` | the binary |

Postgres tests run only when `PG_TEST_URL` is set, for example `postgres://postgres:test@127.0.0.1:55432/postgres`.

## Limits

- Postgres connections are not encrypted and do not reconnect.
- A value a sink rejects stalls that view for that sink until the data is fixed.
- Because selectors also match deletions, every deleted document in the database reaches c2s, whatever its type. Those for documents c2s never stored change nothing.
