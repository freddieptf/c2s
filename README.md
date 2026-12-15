# c2s

Keeps SQL tables up to date from a CouchDB `_changes` feed, incrementally.

```
CouchDB _changes ─▶ source ─▶ engine ─▶ outbox ─▶ sinks (SQLite, Postgres)
                              (one SQLite transaction per batch)
```

## Run

```
CONN_STR=https://user:pass@couch.example/medic PG_URL=postgres://... c2s [stream.yml]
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

**`feeds[]`**

| Key | Meaning |
|---|---|
| `id` | Feed name. |
| `selector` | JSON body of the `_changes` request, usually `{"selector": {...}}`. |
| `fields[]` | Columns stored for each document. |

**`feeds[].fields[]`**

| Key | Meaning |
|---|---|
| `name` | Column name. |
| `expr` | SQLite expression over `doc`, the document JSON. For example `doc->'fields'->>'patient_id'`. |
| `type` | `text`, `integer`, `real`, `boolean` or `timestamp`. |

Timestamps are read as `YYYY-MM-DD`, with an optional time (`HH:MM[:SS[.fff]]`, after a space or `T`) and an optional trailing `Z`. Other zone offsets are refused. Sinks store them as `YYYY-MM-DD HH:MM:SS[.fff]`.

**`views[]`** (all views)

| Key | Meaning |
|---|---|
| `name` | View and table name. |
| `from` | Feed id. |
| `sinks` | Sink ids that receive the view. Default all. An empty list keeps the view only in the state file. |

A view is a copy or an aggregate.

*Copy: one row per document*

| Key | Meaning |
|---|---|
| `key` | Required. Columns that identify a row, such as `[id]`. |
| `fields` | Columns to include, from the feed's fields. Default all. |

*Aggregate: one row per group*

| Key | Meaning |
|---|---|
| `group_by[]` | Required. `name`, `expr` (SQLite expression over the feed's field names), and optional `type` (default `text`). |
| `aggregates[]` | Required. See below. |

**`aggregates[]`**

| Key | Meaning |
|---|---|
| `name` | Column name. |
| `count` | Expression. Counts documents where it is not NULL. |
| `sum` | Expression. Sums it over documents. |
| `where` | Optional condition. Only matching documents count. |
| `type` | `integer` or `real`. Default `integer` for `count`, `real` for `sum`. |

Give each aggregate exactly one of `count` or `sum`. Groups with no documents left are removed.

Editing a feed or view after its state was built is refused at startup, because the stored rows would no longer match. Add a new view instead; it is filled from the stored rows. Changing a view's `sinks` is allowed.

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
- Whether deletions arrive through a `_selector` filter when the tombstone lacks the selected field is untested against a real server.
