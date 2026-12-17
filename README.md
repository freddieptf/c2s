# c2s

Keeps SQL tables up to date from a CouchDB `_changes` feed, incrementally.

```
CouchDB _changes ─▶ source ─▶ engine ─▶ outbox ─▶ sinks
                              (one SQLite transaction per batch)
```

## Supported sinks

| Sink | `type` | Writes to | Notes |
|---|---|---|---|
| SQLite | `sqlite` | A file | Can be read while c2s runs. |
| DuckDB | `duckdb` | A file (needs `--features duckdb` when building) | Can be queried between batches. While another process holds the file open, c2s cannot write it and retries. The file has to be free when c2s starts. |
| Postgres | `postgres` | A schema in a database | The connection is not encrypted. |

Each view becomes a table with the view's name. A sink keeps its own position, so sinks can be mixed, and one that is down catches up later without holding up the others. Their keys are listed in [`docs/config.md`](docs/config.md).

## Run

```
CONN_STR=https://user:pass@couch.example/db PG_URL=postgres://... c2s [stream.yml] [--reprocess <feed>]...
```

Credentials are sent as basic auth and never logged. Keep passwords out of `stream.yml`; a Postgres sink reads its URL from the variable named by `url_env`.

## Config

Copy [`examples/full.yml`](examples/full.yml) to `stream.yml` (ignored by git) and edit it. [`docs/config.md`](docs/config.md) describes every key, joins and aggregates, and which changes can be made once state exists.

## Limits

- Postgres connections are not encrypted and do not reconnect.
- A value a sink rejects stalls that view for that sink until the data is fixed.
- Because selectors also match deletions, every deleted document in the database reaches c2s, whatever its type. Those for documents c2s never stored change nothing.

## Build

```
cargo build --release -p c2s                     # SQLite and Postgres sinks
cargo build --release -p c2s --features duckdb   # also the DuckDB sink
```

DuckDB is compiled into the binary, which takes several minutes the first time. Without it, a config with a `duckdb` sink stops at startup saying so.

## Development

`cargo test --workspace`. The Postgres tests run only when `PG_TEST_URL` is set, for example `postgres://postgres:test@127.0.0.1:55432/postgres`.
