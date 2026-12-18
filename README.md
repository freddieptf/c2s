# c2s

Keeps SQL tables up to date from a document database's changes, incrementally.

```
changes ─▶ source ─▶ engine ─▶ outbox ─▶ sinks
                     (one SQLite transaction per batch)
```

## Supported sources

| Source | `type` | Follows | Notes |
|---|---|---|---|
| CouchDB | `couchdb` (the default) | The `_changes` feed | Anything that speaks the same protocol works too. |
| Postgres table | `postgres` | A table with a `jsonb` document in each row, through logical decoding | Needs `wal_level = logical` and a slot of its own. See [Postgres table feeds](docs/config.md#postgres-table-feeds). |
| MongoDB | `mongodb` | A change stream on one collection | Needs a replica set or a sharded cluster. What the collection holds already is read from the front, as a job. See [MongoDB feeds](docs/config.md#mongodb-feeds). |

## Supported sinks

| Sink | `type` | Writes to | Notes |
|---|---|---|---|
| SQLite | `sqlite` | A file | Can be read while c2s runs. |
| DuckDB | `duckdb` | A file (needs `--features duckdb` when building) | Can be queried between batches. While another process holds the file open, c2s cannot write it and retries. The file has to be free when c2s starts. |
| Postgres | `postgres` | A schema in a database | Uses TLS when the server offers it, and opens the connection again if it is lost. |
| MySQL, MariaDB | `mysql` | The database the address names | MySQL 8 or later, or MariaDB 10.5 or later. Text compares exactly. Key columns of text are `VARCHAR(255)` at most, and other text is `LONGTEXT`. TLS is asked for in the address, as `?require_ssl=true`, or by giving `ca_file`. |

Each view becomes a table with the view's name. A sink keeps its own position, so sinks can be mixed, and one that is down catches up later without holding up the others. Their keys are listed in [`docs/config.md`](docs/config.md).

## Run

```
CONN_STR=https://user:pass@couch.example/db PG_URL=postgres://... c2s [OPTIONS] [stream.yml]
```

| Option | Meaning |
|---|---|
| `--reprocess <feed>` | Read the feed again from its first change, as a background job while the feed is followed as before, with no change to the config. Can be given more than once. See [Changing the config](docs/config.md#changing-the-config). |
| `-h`, `--help` | Print the usage. |
| `-V`, `--version` | Print the version. |

Credentials are sent as basic auth and never logged. Passwords are not written in `stream.yml`. It names the environment variable or the file that holds each address and password, and a file is read again after a failure, so a rotated password is picked up. See [Connections](#connections).

## Connections

The address of a server, and the credentials for it, are never written in the config. Each feed and each Postgres sink names where to read them. Every key can be given as an environment variable (`_env`) or as a file (`_file`), but not both.

| Key | Meaning |
|---|---|
| `url_env`, `url_file` | The address, such as `https://couch.example/db`, `mongodb://host/?replicaSet=rs0`, `postgres://host/db` or `mysql://host/db`. It may include the user and password, as `https://user:pass@couch.example/db`. Required for a Postgres or MySQL sink. For a feed the default is `url_env: CONN_STR`. |
| `user_env`, `user_file` | The user, when it is not in the address. |
| `password_env`, `password_file` | The password, when it is not in the address. |
| `ca_file` | A PEM file of certificates to trust besides the system's, for a server with a private certificate authority. |
| `client_cert_file`, `client_key_file` | A PEM certificate and its private key, for a server that asks the client for one. Give both. Not for MongoDB, where `tlsCertificateKeyFile` goes in the address, and not for MySQL. |

- **Rotation.** The address, credentials and certificates are read again each time a connection is opened, which for CouchDB is after every failed request and for Postgres is when the connection is lost. Change the file, and the next retry uses it. An environment variable cannot change while the process runs, so use files if you need this.
- A `like` feed takes its own connection keys.

For least privilege, give c2s a CouchDB user that can only read the databases it follows, and a Postgres role that can only create and write in its own schema.

## Health and metrics

Set `http: 127.0.0.1:9090` in the config and c2s serves three pages there. Without it, no port is opened.

| Page | Answers |
|---|---|
| `/healthz` | 200 while the engine answers and every sink's worker is running, 503 otherwise. Fit for a liveness probe. |
| `/readyz` | 200 once every feed has been read and is at most `max_pending` changes behind, and no sink is stuck. 503 with the reasons otherwise, such as `sink warehouse has 1200 rows waiting and has taken none for 312s`. A backfill running does not make it unready. |
| `/metrics` | The Prometheus text format. |

The metrics, all prefixed `c2s_`:

| Metric | Labels | Meaning |
|---|---|---|
| `feed_pending_changes` | `feed` | Changes CouchDB had left after its last answer, which is how far behind the feed is. |
| `feed_documents_total`, `feed_batches_total` | `feed` | Applied from the feed. |
| `feed_errors_total`, `feed_failing` | `feed` | Failed requests to CouchDB, and whether the last one failed. |
| `feed_last_answer_seconds`, `feed_last_apply_seconds` | `feed` | Time since CouchDB answered, and since a batch was applied. |
| `feed_backfill_running`, `feed_backfill_documents` | `feed` | The job that reads a feed again, and how far it has got. |
| `sink_rows_total`, `sink_failures_total`, `sink_failing` | `sink` | Rows taken, deliveries that failed, and whether the last one did. |
| `sink_stuck`, `sink_current_seconds` | `sink` | Owed rows and nothing taken for too long, and time since the sink last had everything. |
| `sink_owed_rows`, `sink_owed_batches` | `sink`, `view` | What a sink has not taken yet. |
| `source_rows`, `view_rows`, `outbox_rows` | `source` or `view` | What is stored and what is kept for slow sinks. |
| `ready`, `batch`, `uptime_seconds`, `build_info` | | The process. |

The pages carry counts and times, never addresses, passwords or documents. They have no login, so bind them to a loopback address or a network that only your monitor can reach. The limits are in [`docs/config.md`](docs/config.md#http).

## Config

Copy an example from [`examples/`](examples) to `stream.yml` (ignored by git) and edit it. [`full.yml`](examples/full.yml) shows every kind of key. The others are short and each shows one thing: [`minimal.yml`](examples/minimal.yml), [`aggregates.yml`](examples/aggregates.yml), [`join.yml`](examples/join.yml), [`two-databases.yml`](examples/two-databases.yml), [`postgres-and-duckdb.yml`](examples/postgres-and-duckdb.yml), [`secure-connections.yml`](examples/secure-connections.yml), [`monitoring.yml`](examples/monitoring.yml), [`mongodb.yml`](examples/mongodb.yml), [`postgres-source.yml`](examples/postgres-source.yml) and [`mysql.yml`](examples/mysql.yml). [`docs/config.md`](docs/config.md) describes every key, joins and aggregates, and which changes can be made once state exists.

## Limits

- A value a sink rejects stalls that view for that sink until the data is fixed.

## Build

```
cargo build --release -p c2s                     # SQLite and Postgres sinks
cargo build --release -p c2s --features duckdb   # also the DuckDB sink
```

DuckDB is compiled into the binary, which takes several minutes the first time. Without it, a config with a `duckdb` sink stops at startup saying so.

## Development

`cargo test --workspace`. The Postgres tests run only when `PG_TEST_URL` is set, for example `postgres://postgres:test@127.0.0.1:55432/postgres`.
