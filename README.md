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
| Postgres | `postgres` | A schema in a database | Uses TLS when the server offers it, and opens the connection again if it is lost. |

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
| `url_env`, `url_file` | The address, such as `https://couch.example/db` or `postgres://host/db`. It may include the user and password, as `https://user:pass@couch.example/db`. Required for a Postgres sink. For a feed the default is `url_env: CONN_STR`. |
| `user_env`, `user_file` | The user, when it is not in the address. |
| `password_env`, `password_file` | The password, when it is not in the address. |
| `ca_file` | A PEM file of certificates to trust besides the system's, for a server with a private certificate authority. |
| `client_cert_file`, `client_key_file` | A PEM certificate and its private key, for a server that asks the client for one. Give both. |

- **Rotation.** The address, credentials and certificates are read again each time a connection is opened, which for CouchDB is after every failed request and for Postgres is when the connection is lost. Change the file, and the next retry uses it. An environment variable cannot change while the process runs, so use files if you need this.
- A `like` feed takes its own connection keys.

For least privilege, give c2s a CouchDB user that can only read the databases it follows, and a Postgres role that can only create and write in its own schema.

## Config

Copy an example from [`examples/`](examples) to `stream.yml` (ignored by git) and edit it. [`full.yml`](examples/full.yml) shows every kind of key. The others are short and each shows one thing: [`minimal.yml`](examples/minimal.yml), [`aggregates.yml`](examples/aggregates.yml), [`join.yml`](examples/join.yml), [`two-databases.yml`](examples/two-databases.yml), [`postgres-and-duckdb.yml`](examples/postgres-and-duckdb.yml) and [`secure-connections.yml`](examples/secure-connections.yml). [`docs/config.md`](docs/config.md) describes every key, joins and aggregates, and which changes can be made once state exists.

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
