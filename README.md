# c2s

Keeps SQL tables up to date from a CouchDB `_changes` feed, incrementally.

```
CouchDB _changes ─▶ source ─▶ engine ─▶ outbox ─▶ sinks (SQLite, Postgres)
                              (one SQLite transaction per batch)
```

- The engine keeps one small row per document: only the `fields` you declare, not the JSON.
- A changed document's old row counts as -1 and its new row as +1. Views are updated from those weights, so a batch costs in proportion to its size, not the size of the history.
- Each view's changed output rows go to an outbox. Every sink reads it at its own pace and keeps its own position, so one slow or broken sink does not hold up the others.
- A sink that is new, or that lost its data, gets a snapshot of the view.

## Run

```
CONN_STR=https://user:pass@couch.example/medic PG_URL=postgres://... c2s [stream.yml]
```

Credentials are sent as basic auth and never logged. Keep passwords out of `stream.yml`; a Postgres sink reads its URL from the variable named by `url_env`.

## Config

See `stream.yml`. Feeds select documents and declare `fields`, each an SQLite expression over `doc` with a type (`text`, `integer`, `real`, `boolean`, `timestamp`). Views are either:

- a copy: one row per document, with a `key`; or
- an aggregate: `group_by` expressions and `count` / `sum` aggregates, each with an optional `where`.

Editing a feed or view after its state was built is refused at startup, because the stored rows would no longer match. Add a new view instead; it is filled from the stored rows.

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
