# Config reference

The examples are in [`examples/`](../examples). Copy one to `stream.yml` (ignored by git) and edit it. Unknown keys are rejected. Names of feeds, sinks, views, fields and columns use letters, digits and `_`, start with a letter, and are unique.

**Top level**

| Key | Meaning |
|---|---|
| `state` | Path of the engine's own SQLite file. Default `c2s-state.sqlite`. |
| `sinks` | Output sinks. |
| `feeds` | What to read, from CouchDB, MongoDB or a Postgres table. |
| `views` | Tables to maintain. |
| `http` | Optional. Where to serve health checks and metrics, as `127.0.0.1:9090` or as the keys below. Without it, no port is opened. |

**`http`**

| Key | Meaning |
|---|---|
| `listen` | Required in the long form. An address and port, such as `127.0.0.1:9090` or `[::1]:9090`. Use `0.0.0.0` only on a network you trust: the pages have no login. |
| `max_pending` | A feed that is more than this many changes behind is not ready. Default 10000. |
| `stuck_after` | Seconds. A feed with no answer from CouchDB and no batch applied for this long, or a sink that is owed rows and has taken none for this long, is stuck, and the process is not ready. A feed with nothing new gets another 30 seconds, the time CouchDB holds a request open. Default 300. |

**`sinks[]`**

| Key | Meaning |
|---|---|
| `id` | Name used by `views[].sinks`. |
| `type` | `sqlite`, `duckdb`, `postgres` or `mysql`. |
| `path` | `sqlite` and `duckdb` only. File to write. Two `duckdb` sinks cannot share one. |
| `schema` | `postgres` only. Default `public`. |
| connection keys | `postgres` and `mysql` only, and required there. See [Connections](../README.md#connections). A `mysql` address names its database, as `mysql://user@host/database`, and the sink takes no `schema`. Giving `ca_file` to a `mysql` sink turns TLS on, as `require_ssl=true` does. |

**`feeds[]`** — one stream of changes from one CouchDB database, MongoDB collection or Postgres table

| Key | Meaning |
|---|---|
| `id` | Feed name. Its position in the stream is stored under this name. |
| `type` | `couchdb` (the default), `mongodb` or `postgres`. |
| `database`, `collection` | `mongodb` only, and required there. A CouchDB address names its database. |
| `table`, `id_column`, `doc_column` | `postgres` only. The table, as `name` or `schema.name`, and the columns that hold each row's id and its `jsonb` document. The columns default to `id` and `doc`. |
| `selector` | CouchDB: JSON body of the `_changes` request, `{"selector": {...}}`. c2s adds `{"_deleted": true}` as an alternative, because a deleted document keeps no fields for a selector to match. MongoDB: a query filter, such as `{"kind": "order"}`. Postgres: a JSON object that wanted documents contain, as `doc @> selector` decides it. Use `{}` for every document. |
| connection keys | Where the CouchDB address and credentials come from. See [Connections](../README.md#connections). The address is read from `CONN_STR` when none is given. |
| `batch_size` | Changes asked of CouchDB at a time, 1 to 50000. Default 1000. Larger batches mean fewer round trips and more memory. A `like` feed takes its original's value unless it sets its own. |
| `sources[]` | The types of documents the feed carries. |
| `fields[]` | Shorthand for a single source named like the feed, with no `where`. Give `fields` or `sources`, not both. |
| `like` | Name of another feed of the same `type`. See *Several feeds with the same shape*. |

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

## MongoDB feeds

```yaml
feeds:
  - id: shop
    type: mongodb
    database: shop
    collection: orders
    url_env: MONGO_URL        # mongodb://user:pass@host/?replicaSet=rs0
    selector: '{"kind": "order"}'
    fields:
      - {name: id, expr: "doc->>'_id'", type: text}
```

- **Needs a replica set** (a single node is fine) **or a sharded cluster**, because it follows a change stream. A standalone server is refused with a message that says so.
- **Documents.** `doc` is the document as JSON, with a few types made into what a view can read: an object id is its hex string, a date is an RFC 3339 string (`2024-05-06T07:08:09.123Z`), a decimal is its text, and 32 and 64-bit integers and doubles are numbers. `_id` is kept as text in the row, however it is stored.
- **First run.** The stream starts at the time c2s first opens it. What the collection holds already is read from the front, by `_id`, as a job next to the stream, in the same way `--reprocess` reads a feed again. Changes made meanwhile are never overwritten by older documents. The collection should use one type of `_id`, since reading it in order uses `$gt`, which compares within a type.
- **Position.** It is the stream's resume token, kept after every batch. A restart carries on from it. If c2s was down for longer than the oplog covers, the server refuses the token, and c2s stops with its error. Delete the state file and each sink's tables to start over.
- **Ids.** An `_id` becomes text, and all the ids of a collection have to be of one kind: strings, object ids, or numbers (7 and 7.0 are one id, as in MongoDB). The string `"7"` and the number 7 would otherwise be one document, so a collection that mixes kinds stops the feed with a message. This is checked each time c2s starts, against the lowest and the highest `_id` among the documents the selector matches, and again for each document that arrives later. Documents the selector does not match may have other ids, and their deletions are ignored.
- **Deletions** arrive as deletions. A document that is updated so that it no longer matches the selector is not seen as changed, which is how a CouchDB selector behaves too. `--reprocess` removes such rows.
- **Revisions.** MongoDB documents have none, so the cluster time of a change takes their place when a job and the stream meet.
- **Connection.** Everything goes in the address (`tls=true`, `authSource`, `replicaSet`, `tlsCertificateKeyFile`). `user_*`, `password_*` and `ca_file` can be used as well. The address is read again after every failed request.

## Postgres table feeds

For a table that keeps one JSON document in each row.

```yaml
feeds:
  - id: records
    type: postgres
    table: app.documents       # id text primary key, doc jsonb
    url_env: SOURCE_URL        # postgres://user:pass@host/db
    selector: '{"kind": "order"}'
    fields:
      - {name: id, expr: "doc->>'_id'", type: text}
```

- **How it follows.** Through logical decoding. c2s makes a publication and a replication slot of its own, named `c2s_<feed id>` in lower case (so a Postgres feed's id has 59 characters at most), and reads them with the slot's SQL functions over an ordinary connection. Changes arrive a whole transaction at a time, in order, and without polling the table. With nothing new it asks again every second.
- **What the server needs.** `wal_level = logical` (a restart if it is not), a free replication slot (`max_replication_slots`), and a role that has `REPLICATION` or is a superuser and that can `SELECT` the table. The role also needs to own the table to create the publication, or the publication can be made beforehand with `CREATE PUBLICATION c2s_<feed id> FOR TABLE ...`.
- **A publication that is already there** is used if it has this table and no other, and is replaced if it has another, as when `table:` was changed for a feed. The role needs the right to do that.
- **The slot holds the server's log.** The log is kept from the last position c2s confirmed, which is a position the sinks' engine has stored, never one that was only read. After a crash the changes since are read again. Stopping c2s for a while is safe, and the log is released as it catches up. A c2s that never comes back has to have its slot dropped with `SELECT pg_drop_replication_slot('c2s_<feed id>')`, or the disk fills.
- **Selecting numbers.** The selector compares whole numbers exactly, as `@>` does, so 9007199254740993 and 9007199254740992 are different, and 1 equals 1.0.
- **The table.** The id column has to be the primary key, so that a deletion says which row it was (or the table has `REPLICA IDENTITY FULL`). The document column has to be `jsonb`. A `TRUNCATE` stops the feed with a message, since it leaves no rows to say what was removed. To carry on, delete the state file and each sink's tables, which starts the feed over.
- **Documents.** `doc` is the document, with `_id` added as the text of the id column. A row that stops matching the selector, or whose id changes, is removed from the stored rows.
- **First run.** The slot starts at the time c2s first connects. The rows the table has already are read from the front, by id, as a job next to the slot, in the same way `--reprocess` reads a feed again. Changes made meanwhile are never overwritten by older rows. Starting with a new state file replaces a slot that was left behind.
- **Position.** It is a position in the server's log, confirmed to the server before each request, so a crash between applying a batch and confirming it only means the batch is read once more.
- **Connection.** The usual keys, including TLS files. They are read again after a failure.

## Several feeds with the same shape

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

## Joins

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

- Sums and averages of `real` values are kept by adding and subtracting each change, so floating point rounding builds up over many changes: a group can show a sum that no set of rows would give exactly (0.1 + 0.2 - 0.2 is not 0.1). Integer sums are exact.
- `avg` keeps a sum and a count next to the column. The sum is real even for integers, so it is exact only up to 2^53.
- `min` and `max` keep only the extreme. A new value is merged into it. When a removed document held the stored extreme, the group's new extreme is looked up in an index of the source's rows, made for it on the group keys and the value (one for a `min` and a `max` of the same value). That costs the same for a group of ten rows and a group of a million, and the index adds a little to each write of the source. The group expressions must give the same result every time they are evaluated.
- `count_distinct` keeps a table of every distinct value in each group, with how many documents hold it, because a value can only be dropped once nobody holds it. On a column that differs in every document that is about one row per document.

## A sink that lost its place

Each sink keeps its own position in a table next to the view's tables. If a sink's position is gone or older than what the outbox still holds (a restore from a backup, a dropped position table), c2s sends it the whole view as inserts, and rows it holds that are no longer in the view are not removed. Empty the view's tables in that sink first, and the snapshot fills them. The snapshot is sent in parts of about 10,000 rows, read a part at a time, so a big view is never held in memory and ingestion goes on between the parts. The sink's position is recorded after the last part, so a snapshot that was cut short is sent again from the start. While one is sent, the state's write-ahead log cannot be reset, so it grows with what is written meanwhile. The log warns when a snapshot has run for over a minute.

## Changing the config

The state file is built from the config, and most changes can be made later:

| Change | What happens |
|---|---|
| A new view | It is filled from the rows already stored, and its sinks start from a snapshot. |
| A view's `sinks` | Applied. |
| A copy view gets more columns, by a new field in its source or a longer `fields` list | The columns are added at the end of the view's table and of the sinks' tables, and filled. |
| A new source in a feed that was already read | Its table is created and the feed is read again, as described below, to fill it. |
| A new field in a source, or a changed `expr` or `where` | The feeds of the source are read again. Rows that changed are corrected, and the views and sinks receive only the difference. |
| A field taken out of a source | Its column is dropped, and nothing is read again. A view that still uses it is refused at startup. |
| A field's `type` | If no view uses the field: its column is made again with the new type, and the feed is read again to fill it. A view that uses it is refused, since its column keeps the old type. |
| A field renamed | A field taken out and another put in, so the feed is read again to fill the new one. A copy view that listed the old name has to change too, which is refused: add a view with the new name. |
| A second feed (`like`) for a source | Its table gets the `feed` column. The rows stored so far belong to the feed that was read, and the new feed is read from the start. |

**Reading a feed again** is a job of its own, next to the reader that follows the feed:

- The reader that follows the feed carries on from where it was, with the new config from its first batch, so changes made after the restart are up to date at once.
- The job reads the feed from its first change up to where it ends, and ends. Its position is stored, so it carries on after a restart. The log says when it starts and when it is done.
- A document the following reader applied while the job runs is not overwritten by the job's older copy of it. The following reader notes what it applied, and the notes are dropped when the job ends.
- Documents that did not change cost no work, so the views are not rebuilt and nothing is sent to the sinks for them. It still reads the whole database from CouchDB.
- When the job has read to the end, a stored row of a document that neither the job nor the following reader met is removed, with the views and sinks following. That is a document that was purged from CouchDB, which leaves no change to read. The log says how many.
- Until the job is done, rows that were not read yet still have what they had before: a new field is empty in them.

`--reprocess <feed>` starts the same job without any change to the config, for instance to pick up documents lost to an outage. Giving it for a feed that was never read does nothing, since that feed reads from the start anyway.

These are refused at startup, with a message saying why:

- Any other change to a view's own definition (a column taken out of `fields`, or a change to `key`, `group_by`, `aggregates` or `join`). Add a new view under another name instead.
- A view that cannot run: an expression that uses a field the source does not have, or has a mistake. The views are run once on no rows at startup to find this.
- A new type for a field that a view uses, since the view's column keeps its type. Add a view under another name, and take the old one out.
- Taking a feed out of a source, or going back from several feeds to one.

To start over, delete the state file and the sinks' tables. A document that was purged from CouchDB, not deleted, leaves no change to read, so it stays until the feed is read again (`--reprocess <feed>`), which removes the rows of documents it does not meet.
