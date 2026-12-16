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

Copy [`examples/full.yml`](examples/full.yml) to `stream.yml` (ignored by git) and edit it. [`docs/config.md`](docs/config.md) describes every key, joins and aggregates, and which changes can be made once state exists.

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
