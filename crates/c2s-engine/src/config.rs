//! The YAML config, checked and turned into definitions the engine uses.

use std::collections::HashSet;

use c2s_core::{Column, ColumnType, Connection, Endpoint, SecretRef, TlsFiles, ViewSchema};
use serde::Deserialize;
use serde_json::json;

#[derive(Clone, Debug)]
pub struct Config {
    /// Where the engine keeps its own state.
    pub state: String,
    pub feeds: Vec<Feed>,
    pub sources: Vec<Source>,
    pub sinks: Vec<SinkConfig>,
    pub views: Vec<View>,
    /// Where to serve health checks and metrics, if anywhere.
    pub http: Option<Http>,
}

/// The health and metrics page.
#[derive(Clone, Debug, PartialEq)]
pub struct Http {
    pub listen: std::net::SocketAddr,
    pub limits: c2s_core::Limits,
}

/// What a feed reads from.
#[derive(Clone, Debug, PartialEq)]
pub enum FeedKind {
    /// The `_changes` feed of a CouchDB database. The address names the database.
    Couch,
    /// A change stream and the documents of a MongoDB collection.
    Mongo {
        database: String,
        collection: String,
    },
    /// A Postgres table with a `jsonb` document in each row, followed through
    /// logical decoding.
    Postgres {
        table: String,
        id_column: String,
        doc_column: String,
    },
}

/// One stream of changes from a document store. It may carry several types of
/// documents, each kept in its own source.
#[derive(Clone, Debug)]
pub struct Feed {
    pub id: String,
    pub kind: FeedKind,
    /// Where the address and credentials come from.
    pub connection: Connection,
    /// How many changes to ask for at a time. Default 1000.
    pub batch_size: u32,
    /// For CouchDB, the body of a `_selector` filter. For MongoDB, a query
    /// filter. For Postgres, a JSON object that wanted documents contain.
    pub selector: String,
    /// The ids of its sources.
    pub sources: Vec<String>,
}

/// The documents of a feed that match `filter`, kept as one row each with
/// the given fields. Views read from a source.
#[derive(Clone, Debug)]
pub struct Source {
    pub id: String,
    /// The feeds that fill it. When there are several, every row also has a
    /// `feed` column, since ids can repeat from one database to the next.
    pub feeds: Vec<String>,
    /// An SQLite condition over `doc`. Without it every document matches.
    pub filter: Option<String>,
    pub fields: Vec<Field>,
}

#[derive(Clone, Debug)]
pub struct Field {
    pub name: String,
    pub expr: String,
    pub ty: ColumnType,
}

#[derive(Clone, Debug)]
pub struct SinkConfig {
    pub id: String,
    pub kind: SinkKind,
}

#[derive(Clone, Debug)]
pub enum SinkKind {
    Sqlite {
        path: String,
    },
    DuckDb {
        path: String,
    },
    Postgres {
        connection: Connection,
        schema: String,
    },
    /// MySQL or MariaDB. The address names the database.
    MySql {
        connection: Connection,
    },
}

#[derive(Clone, Debug)]
pub struct View {
    pub name: String,
    /// The source the view reads from. With a join, the left one.
    pub source: String,
    pub join: Option<Join>,
    /// What the view's expressions and columns refer to: the source, or for a
    /// join the left source's fields followed by the right source's, named
    /// `<right source>__<field>`.
    pub input: Source,
    /// The sinks that receive the view.
    pub sinks: Vec<String>,
    pub kind: ViewKind,
}

/// Rows of the view's source, each with the row of another source that holds
/// the same values in the `on` fields.
#[derive(Clone, Debug)]
pub struct Join {
    /// The right source.
    pub source: String,
    pub kind: JoinKind,
    /// Pairs of a left field and the right field it must equal. `_id` stands
    /// for the document's own id.
    pub on: Vec<(String, String)>,
    /// Whether a left row can match at most one right row, because the join
    /// is on the right document's id. Otherwise a view's key has to tell the
    /// matches apart.
    pub one: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum JoinKind {
    /// Only rows that have a match.
    Inner,
    /// Every left row, with NULL for the right fields when nothing matches.
    Left,
}

impl Join {
    /// The name the right source's field has in the joined row.
    pub fn field_name(&self, field: &str) -> String {
        format!("{}__{field}", self.source)
    }
}

impl View {
    /// The key columns that come from the right source of a join.
    pub fn right_key(&self) -> Vec<String> {
        let (Some(join), ViewKind::Copy { key, .. }) = (&self.join, &self.kind) else {
            return vec![];
        };
        let prefix = join.field_name("");
        key.iter()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect()
    }
}

#[derive(Clone, Debug)]
pub enum ViewKind {
    /// One row per document.
    Copy {
        columns: Vec<String>,
        key: Vec<String>,
    },
    Aggregate {
        group_by: Vec<GroupKey>,
        aggregates: Vec<Aggregate>,
    },
}

#[derive(Clone, Debug)]
pub struct GroupKey {
    pub name: String,
    pub expr: String,
    pub ty: ColumnType,
}

#[derive(Clone, Debug)]
pub struct Aggregate {
    pub name: String,
    pub function: Function,
    pub filter: Option<String>,
    pub ty: ColumnType,
}

#[derive(Clone, Debug)]
pub enum Function {
    Count(String),
    Sum(String),
    /// These four keep state of their own, see `aggregate`.
    Min(String),
    Max(String),
    CountDistinct(String),
    Avg(String),
}

impl Function {
    pub fn name(&self) -> &'static str {
        match self {
            Function::Count(_) => "count",
            Function::Sum(_) => "sum",
            Function::Min(_) => "min",
            Function::Max(_) => "max",
            Function::CountDistinct(_) => "count_distinct",
            Function::Avg(_) => "avg",
        }
    }

    pub fn expr(&self) -> &str {
        match self {
            Function::Count(e)
            | Function::Sum(e)
            | Function::Min(e)
            | Function::Max(e)
            | Function::CountDistinct(e)
            | Function::Avg(e) => e,
        }
    }
}

impl Source {
    /// Whether `name` holds the document's own id, which no other document of
    /// the same feed has.
    pub fn is_doc_id(&self, name: &str) -> bool {
        name == "_id"
            || self
                .field(name)
                .is_some_and(|f| f.expr.replace(' ', "") == "doc->>'_id'")
    }

    /// The type of a field, or of `_id`.
    pub fn type_of(&self, name: &str) -> Option<ColumnType> {
        match name {
            "_id" => Some(ColumnType::Text),
            _ => self.field(name).map(|f| f.ty),
        }
    }

    pub fn shared(&self) -> bool {
        self.feeds.len() > 1
    }

    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Changes whenever the stored rows would have to change.
    pub fn definition(&self) -> String {
        let fields: Vec<_> = self
            .fields
            .iter()
            .map(|f| json!([f.name, f.expr, format!("{:?}", f.ty)]))
            .collect();
        // What a source has not used yet is left out, so that the text of an
        // older one stays what it was.
        let mut definition = json!({ "fields": fields });
        if let Some(filter) = &self.filter {
            definition["where"] = json!(filter);
        }
        if self.shared() {
            definition["feeds"] = json!(self.feeds);
        }
        definition.to_string()
    }
}

impl View {
    /// The columns the view has, in order, with its key.
    pub fn schema(&self, source: &Source) -> ViewSchema {
        let (columns, key) = match &self.kind {
            ViewKind::Copy { columns, key } => (
                columns
                    .iter()
                    .map(|name| Column {
                        name: name.clone(),
                        ty: source.field(name).map_or(ColumnType::Text, |f| f.ty),
                    })
                    .collect(),
                key.clone(),
            ),
            ViewKind::Aggregate {
                group_by,
                aggregates,
            } => {
                let keys = group_by.iter().map(|g| Column {
                    name: g.name.clone(),
                    ty: g.ty,
                });
                let totals = aggregates.iter().map(|a| Column {
                    name: a.name.clone(),
                    ty: a.ty,
                });
                (
                    keys.chain(totals).collect(),
                    group_by.iter().map(|g| g.name.clone()).collect(),
                )
            }
        };
        ViewSchema {
            name: self.name.clone(),
            columns,
            key,
        }
    }

    /// Changes whenever the view's rows would have to change. It does not
    /// cover the source's fields: if those change, the source is read again
    /// and the view follows by the difference.
    pub fn definition(&self) -> String {
        let kind = match &self.kind {
            ViewKind::Copy { columns, key } => json!({ "columns": columns, "key": key }),
            ViewKind::Aggregate {
                group_by,
                aggregates,
            } => json!({
                "group_by": group_by
                    .iter()
                    .map(|g| json!([g.name, g.expr, format!("{:?}", g.ty)]))
                    .collect::<Vec<_>>(),
                "aggregates": aggregates
                    .iter()
                    .map(|a| {
                        let function = a.function.name();
                        let expr = a.function.expr();
                        json!([a.name, function, expr, a.filter, format!("{:?}", a.ty)])
                    })
                    .collect::<Vec<_>>(),
            }),
        };
        let mut definition = json!({ "kind": kind });
        if let Some(join) = &self.join {
            definition["join"] = json!([join.source, format!("{:?}", join.kind), join.on]);
        }
        definition.to_string()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    #[serde(default = "default_state")]
    state: String,
    feeds: Vec<RawFeed>,
    #[serde(default)]
    sinks: Vec<RawSink>,
    views: Vec<RawView>,
    #[serde(default)]
    http: Option<RawHttp>,
}

/// An address alone, or the address with the limits.
#[derive(Deserialize)]
#[serde(untagged)]
enum RawHttp {
    Listen(String),
    Full(RawHttpFull),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHttpFull {
    listen: String,
    max_pending: Option<u64>,
    /// Seconds.
    stuck_after: Option<u64>,
}

fn http(raw: RawHttp) -> Result<Http, String> {
    let (listen, max_pending, stuck_after) = match raw {
        RawHttp::Listen(listen) => (listen, None, None),
        RawHttp::Full(full) => (full.listen, full.max_pending, full.stuck_after),
    };
    let listen = listen
        .parse()
        .map_err(|_| format!("http: `{listen}` is not an address like 127.0.0.1:9090"))?;
    let mut limits = c2s_core::Limits::default();
    if let Some(max) = max_pending {
        limits.max_pending = max;
    }
    if let Some(seconds) = stuck_after {
        if seconds == 0 {
            return Err("http: `stuck_after` is in seconds, and has to be above 0".into());
        }
        limits.stuck_after = std::time::Duration::from_secs(seconds);
    }
    Ok(Http { listen, limits })
}

fn default_state() -> String {
    "c2s-state.sqlite".into()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFeed {
    id: String,
    /// `couchdb` (the default), `mongodb` or `postgres`.
    r#type: Option<String>,
    database: Option<String>,
    collection: Option<String>,
    table: Option<String>,
    id_column: Option<String>,
    doc_column: Option<String>,
    url_env: Option<String>,
    url_file: Option<String>,
    user_env: Option<String>,
    user_file: Option<String>,
    password_env: Option<String>,
    password_file: Option<String>,
    ca_file: Option<String>,
    client_cert_file: Option<String>,
    client_key_file: Option<String>,
    batch_size: Option<u32>,
    /// Takes the selector and sources of another feed.
    like: Option<String>,
    selector: Option<String>,
    /// A feed with only `fields` has one source, named like the feed.
    fields: Option<Vec<RawField>>,
    sources: Option<Vec<RawSource>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSource {
    id: String,
    #[serde(rename = "where")]
    filter: Option<String>,
    fields: Vec<RawField>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawField {
    name: String,
    expr: String,
    r#type: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSink {
    id: String,
    r#type: String,
    path: Option<String>,
    schema: Option<String>,
    url_env: Option<String>,
    url_file: Option<String>,
    user_env: Option<String>,
    user_file: Option<String>,
    password_env: Option<String>,
    password_file: Option<String>,
    ca_file: Option<String>,
    client_cert_file: Option<String>,
    client_key_file: Option<String>,
}

/// The keys that say how to reach a server, as written.
#[derive(Default)]
struct RawConnection {
    url_env: Option<String>,
    url_file: Option<String>,
    user_env: Option<String>,
    user_file: Option<String>,
    password_env: Option<String>,
    password_file: Option<String>,
    ca_file: Option<String>,
    client_cert_file: Option<String>,
    client_key_file: Option<String>,
}

macro_rules! raw_connection {
    ($raw:expr) => {
        RawConnection {
            url_env: $raw.url_env,
            url_file: $raw.url_file,
            user_env: $raw.user_env,
            user_file: $raw.user_file,
            password_env: $raw.password_env,
            password_file: $raw.password_file,
            ca_file: $raw.ca_file,
            client_cert_file: $raw.client_cert_file,
            client_key_file: $raw.client_key_file,
        }
    };
}

/// One secret, named by an environment variable or by a file.
fn secret_ref(
    what: &str,
    env: Option<String>,
    file: Option<String>,
) -> Result<Option<SecretRef>, String> {
    match (env, file) {
        (Some(_), Some(_)) => Err(format!("give `{what}_env` or `{what}_file`, not both")),
        (Some(name), None) => Ok(Some(SecretRef::Env(name))),
        (None, Some(path)) => Ok(Some(SecretRef::File(path))),
        (None, None) => Ok(None),
    }
}

impl RawConnection {
    /// Whether any key is there.
    fn is_given(&self) -> bool {
        let keys = [
            &self.url_env,
            &self.url_file,
            &self.user_env,
            &self.user_file,
            &self.password_env,
            &self.password_file,
            &self.ca_file,
            &self.client_cert_file,
            &self.client_key_file,
        ];
        keys.iter().any(|k| k.is_some())
    }

    /// `default_url` is the environment variable to use when no address is given.
    fn read(self, default_url: Option<&str>) -> Result<Connection, String> {
        let url = secret_ref("url", self.url_env, self.url_file)?
            .or_else(|| default_url.map(|name| SecretRef::Env(name.into())))
            .ok_or("it needs `url_env` or `url_file`")?;
        let tls = TlsFiles {
            ca_file: self.ca_file,
            client_cert_file: self.client_cert_file,
            client_key_file: self.client_key_file,
        };
        tls.check()?;
        Ok(Connection {
            endpoint: Endpoint {
                url,
                user: secret_ref("user", self.user_env, self.user_file)?,
                password: secret_ref("password", self.password_env, self.password_file)?,
            },
            tls,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawView {
    name: String,
    from: String,
    sinks: Option<Vec<String>>,
    // copy views
    key: Option<Vec<String>>,
    fields: Option<Vec<String>>,
    // aggregate views
    group_by: Option<Vec<RawGroupKey>>,
    aggregates: Option<Vec<RawAggregate>>,
    join: Option<RawJoin>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawJoin {
    source: String,
    /// `inner` or `left`. Default `inner`.
    kind: Option<String>,
    /// Left field: right field.
    on: std::collections::BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGroupKey {
    name: String,
    expr: String,
    r#type: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAggregate {
    name: String,
    count: Option<String>,
    sum: Option<String>,
    min: Option<String>,
    max: Option<String>,
    count_distinct: Option<String>,
    avg: Option<String>,
    #[serde(rename = "where")]
    filter: Option<String>,
    r#type: Option<String>,
}

impl Config {
    pub fn parse(yaml: &str) -> Result<Config, String> {
        let raw: RawConfig = serde_yml::from_str(yaml).map_err(|e| e.to_string())?;
        identifiers("feed", raw.feeds.iter().map(|f| &f.id))?;
        identifiers("sink", raw.sinks.iter().map(|s| &s.id))?;
        identifiers("view", raw.views.iter().map(|v| &v.name))?;

        let (feeds, sources) = feeds_and_sources(raw.feeds)?;
        slots_fit(&feeds)?;
        identifiers("source", sources.iter().map(|s| &s.id))?;
        let sinks = raw
            .sinks
            .into_iter()
            .map(sink)
            .collect::<Result<Vec<_>, String>>()?;
        duckdb_files_are_apart(&sinks)?;
        let sink_ids: Vec<&str> = sinks.iter().map(|s| s.id.as_str()).collect();
        let views = raw
            .views
            .into_iter()
            .map(|v| {
                let name = v.name.clone();
                view(v, &sources, &sink_ids).map_err(|e| format!("view {name}: {e}"))
            })
            .collect::<Result<_, _>>()?;
        Ok(Config {
            state: raw.state,
            feeds,
            sources,
            sinks,
            views,
            http: raw.http.map(http).transpose()?,
        })
    }

    pub fn feed(&self, id: &str) -> Option<&Feed> {
        self.feeds.iter().find(|f| f.id == id)
    }

    pub fn source(&self, id: &str) -> Option<&Source> {
        self.sources.iter().find(|s| s.id == id)
    }

    /// The sources a feed fills.
    pub fn sources_of<'a>(&'a self, feed: &'a str) -> impl Iterator<Item = &'a Source> {
        self.sources
            .iter()
            .filter(move |s| s.feeds.iter().any(|f| f == feed))
    }
}

fn fields_of(owner: &str, raw: Vec<RawField>) -> Result<Vec<Field>, String> {
    identifiers(&format!("field of {owner}"), raw.iter().map(|x| &x.name))?;
    raw.into_iter()
        .map(|x| {
            let ty = column_type(&x.r#type)?;
            Ok(Field {
                name: x.name,
                expr: x.expr,
                ty,
            })
        })
        .collect()
}

fn batch_size(feed: &str, given: Option<u32>) -> Result<u32, String> {
    match given {
        None => Ok(1000),
        Some(n) if (1..=50_000).contains(&n) => Ok(n),
        Some(_) => Err(format!("feed {feed}: `batch_size` must be from 1 to 50000")),
    }
}

/// What the feed reads from.
fn kind_of(f: &RawFeed) -> Result<FeedKind, String> {
    let id = &f.id;
    let kind = f.r#type.as_deref().unwrap_or("couchdb");
    let given = |what: &str, own: bool| match own {
        true => Ok(()),
        false => Err(format!("feed {id}: `{what}` is not for a {kind} feed")),
    };
    let named = |name: &Option<String>, what: &str| {
        name.clone()
            .filter(|n| !n.is_empty())
            .ok_or_else(|| format!("feed {id}: a {kind} feed needs `{what}`"))
    };
    let no_tls_identity = f.client_cert_file.is_none() && f.client_key_file.is_none();
    let mongo_keys = f.database.is_none() && f.collection.is_none();
    let table_keys = f.table.is_none() && f.id_column.is_none() && f.doc_column.is_none();
    match kind {
        "couchdb" => {
            given("database` and `collection", mongo_keys)?;
            given("table`, `id_column` and `doc_column", table_keys)?;
            Ok(FeedKind::Couch)
        }
        "mongodb" => {
            given("table`, `id_column` and `doc_column", table_keys)?;
            if !no_tls_identity {
                return Err(format!(
                    "feed {id}: for mongodb, put `tlsCertificateKeyFile` in the address instead of `client_cert_file` and `client_key_file`"
                ));
            }
            Ok(FeedKind::Mongo {
                database: named(&f.database, "database")?,
                collection: named(&f.collection, "collection")?,
            })
        }
        "postgres" => {
            given("database` and `collection", mongo_keys)?;
            let column = |name: &Option<String>, what: &str, default: &str| match name {
                None => Ok(default.to_string()),
                Some(n) if !n.is_empty() => Ok(n.clone()),
                Some(_) => Err(format!("feed {id}: `{what}` is empty")),
            };
            Ok(FeedKind::Postgres {
                table: named(&f.table, "table")?,
                id_column: column(&f.id_column, "id_column", "id")?,
                doc_column: column(&f.doc_column, "doc_column", "doc")?,
            })
        }
        other => Err(format!(
            "feed {id}: unknown type {other:?}, expected couchdb, mongodb or postgres"
        )),
    }
}

/// The name of the replication slot and the publication of a Postgres feed.
/// Postgres allows lower case letters, digits and `_`, up to 63 characters.
pub fn slot_name(feed: &str) -> String {
    format!("c2s_{}", feed.to_ascii_lowercase())
}

/// A Postgres feed has a slot of its own, and its name has to fit. Two
/// feed ids that differ only in case are refused already, so slots do not clash.
fn slots_fit(feeds: &[Feed]) -> Result<(), String> {
    for feed in feeds
        .iter()
        .filter(|f| matches!(f.kind, FeedKind::Postgres { .. }))
    {
        let slot = slot_name(&feed.id);
        if slot.len() > 63 {
            return Err(format!(
                "feed {}: its replication slot name {slot} is over 63 characters, so the feed id has to be 59 or fewer",
                feed.id
            ));
        }
    }
    Ok(())
}

/// The selector as the feed reads it.
fn selector_for(kind: &FeedKind, id: &str, selector: &str) -> Result<String, String> {
    match kind {
        FeedKind::Couch => with_deletions(selector).map_err(|e| format!("feed {id}: {e}")),
        FeedKind::Mongo { .. } | FeedKind::Postgres { .. } => {
            let filter: serde_json::Value = serde_json::from_str(selector)
                .map_err(|e| format!("feed {id}: selector is not valid JSON: {e}"))?;
            match filter.is_object() {
                true => Ok(selector.to_string()),
                false => Err(format!("feed {id}: selector must be a JSON object")),
            }
        }
    }
}

fn feeds_and_sources(raw: Vec<RawFeed>) -> Result<(Vec<Feed>, Vec<Source>), String> {
    let (likes, own): (Vec<_>, Vec<_>) = raw.into_iter().partition(|f| f.like.is_some());
    let mut feeds = Vec::new();
    let mut sources: Vec<Source> = Vec::new();

    for f in own {
        let selector = f
            .selector
            .clone()
            .ok_or_else(|| format!("feed {}: `selector` is required", f.id))?;
        let kind = kind_of(&f)?;
        let selector = selector_for(&kind, &f.id, &selector)?;
        let mut ids = Vec::new();
        match (f.fields, f.sources) {
            (Some(fields), None) => {
                ids.push(f.id.clone());
                sources.push(Source {
                    id: f.id.clone(),
                    feeds: vec![f.id.clone()],
                    filter: None,
                    fields: fields_of(&f.id, fields)?,
                });
            }
            (None, Some(list)) if !list.is_empty() => {
                for s in list {
                    ids.push(s.id.clone());
                    sources.push(Source {
                        fields: fields_of(&s.id, s.fields)?,
                        id: s.id,
                        feeds: vec![f.id.clone()],
                        filter: s.filter,
                    });
                }
            }
            _ => {
                return Err(format!(
                    "feed {}: give either `fields` or a non-empty `sources`",
                    f.id
                ))
            }
        }
        let connection = raw_connection!(f)
            .read(Some("CONN_STR"))
            .map_err(|e| format!("feed {}: {e}", f.id))?;
        feeds.push(Feed {
            batch_size: batch_size(&f.id, f.batch_size)?,
            id: f.id,
            kind,
            connection,
            selector,
            sources: ids,
        });
    }

    for f in likes {
        let target = f.like.clone().expect("partitioned on it");
        if f.selector.is_some() || f.fields.is_some() || f.sources.is_some() {
            return Err(format!(
                "feed {}: a feed that is `like` another has no `selector`, `fields` or `sources` of its own",
                f.id
            ));
        }
        let (selector, ids, inherited, target_kind) = feeds
            .iter()
            .find(|x| x.id == target)
            .map(|x| {
                (
                    x.selector.clone(),
                    x.sources.clone(),
                    x.batch_size,
                    x.kind.clone(),
                )
            })
            .ok_or_else(|| {
                format!(
                    "feed {}: `like` names {target}, which is not a feed with its own definition",
                    f.id
                )
            })?;
        let kind = kind_of(&f)?;
        if std::mem::discriminant(&kind) != std::mem::discriminant(&target_kind) {
            return Err(format!(
                "feed {}: a feed that is `like` {target} has to be of the same type",
                f.id
            ));
        }
        for source in sources.iter_mut().filter(|s| ids.contains(&s.id)) {
            source.feeds.push(f.id.clone());
        }
        let batch_size = match f.batch_size {
            Some(_) => batch_size(&f.id, f.batch_size)?,
            None => inherited,
        };
        let connection = raw_connection!(f)
            .read(Some("CONN_STR"))
            .map_err(|e| format!("feed {}: {e}", f.id))?;
        feeds.push(Feed {
            id: f.id,
            kind,
            connection,
            batch_size,
            selector,
            sources: ids,
        });
    }

    // Rows of a shared source say which feed they came from.
    for source in sources.iter_mut().filter(|s| s.shared()) {
        if source.field("feed").is_some() {
            return Err(format!(
                "source {}: the field name `feed` is reserved, as several feeds fill it",
                source.id
            ));
        }
        source.fields.insert(
            0,
            Field {
                name: "feed".into(),
                expr: "''".into(),
                ty: ColumnType::Text,
            },
        );
    }
    Ok((feeds, sources))
}

/// A deleted document keeps only its id, revision and `_deleted` flag, so a
/// selector on a field of the document never matches it, and the deletion
/// would never reach us. Accepting `{"_deleted": true}` as well delivers it.
/// Deletions of documents we never stored change nothing.
fn with_deletions(body: &str) -> Result<String, String> {
    let mut body: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("selector is not valid JSON: {e}"))?;
    let object = body
        .as_object_mut()
        .ok_or("selector must be a JSON object")?;
    let wanted = object
        .get("selector")
        .filter(|s| s.is_object())
        .cloned()
        .ok_or("selector must have a \"selector\" object")?;
    object.insert(
        "selector".into(),
        json!({ "$or": [wanted, { "_deleted": true }] }),
    );
    Ok(body.to_string())
}

fn column_type(name: &str) -> Result<ColumnType, String> {
    ColumnType::parse(name).ok_or_else(|| {
        format!("unknown type {name:?}, expected text, integer, real, boolean or timestamp")
    })
}

fn sink(raw: RawSink) -> Result<SinkConfig, String> {
    let connection = raw_connection!(raw);
    let (id, schema) = (raw.id, raw.schema);
    let fail = |m: &str| Err(format!("sink {id}: {m}"));
    let kind = match raw.r#type.as_str() {
        "sqlite" | "duckdb" => {
            let Some(path) = raw
                .path
                .filter(|_| schema.is_none() && !connection.is_given())
            else {
                return fail(&format!("a {} sink takes only `path`", raw.r#type));
            };
            match raw.r#type.as_str() {
                "sqlite" => SinkKind::Sqlite { path },
                _ => SinkKind::DuckDb { path },
            }
        }
        "postgres" => {
            if raw.path.is_some() {
                return fail("a postgres sink does not take `path`");
            }
            SinkKind::Postgres {
                connection: connection
                    .read(None)
                    .map_err(|e| format!("sink {id}: {e}"))?,
                schema: schema.unwrap_or_else(|| "public".into()),
            }
        }
        "mysql" => {
            if raw.path.is_some() || schema.is_some() {
                return fail(
                    "a mysql sink takes no `path` or `schema`, its address names the database",
                );
            }
            if connection.client_cert_file.is_some() || connection.client_key_file.is_some() {
                return fail("a mysql sink cannot use `client_cert_file` and `client_key_file`");
            }
            SinkKind::MySql {
                connection: connection
                    .read(None)
                    .map_err(|e| format!("sink {id}: {e}"))?,
            }
        }
        other => {
            return fail(&format!(
                "unknown type {other:?}, expected sqlite, duckdb, postgres or mysql"
            ))
        }
    };
    Ok(SinkConfig { id, kind })
}

/// A DuckDB file must not be opened twice at once by one process.
fn duckdb_files_are_apart(sinks: &[SinkConfig]) -> Result<(), String> {
    let mut paths = std::collections::HashSet::new();
    for sink in sinks {
        let SinkKind::DuckDb { path } = &sink.kind else {
            continue;
        };
        if !paths.insert(path) {
            return Err(format!(
                "sink {}: another duckdb sink writes {path}",
                sink.id
            ));
        }
    }
    Ok(())
}

/// The right source joined to the left one, and the source the view's
/// expressions refer to.
fn join_input(
    view: &str,
    left: &Source,
    raw: RawJoin,
    sources: &[Source],
) -> Result<(Join, Source), String> {
    let right = sources
        .iter()
        .find(|s| s.id == raw.source)
        .ok_or("`join.source` is not a known source")?;
    if right.id == left.id {
        return Err("a source cannot be joined to itself".into());
    }
    if left.shared() != right.shared() {
        return Err("a source filled by several feeds can only be joined to another one".into());
    }
    let kind = match raw.kind.as_deref() {
        None | Some("inner") => JoinKind::Inner,
        Some("left") => JoinKind::Left,
        Some(other) => {
            return Err(format!(
                "unknown join kind {other:?}, expected inner or left"
            ))
        }
    };
    if raw.on.is_empty() {
        return Err("`join.on` must name at least one field".into());
    }
    let mut on = Vec::new();
    for (l, r) in raw.on {
        let (Some(lt), Some(rt)) = (left.type_of(&l), right.type_of(&r)) else {
            return Err(format!("`join.on` has unknown fields {l} and {r}"));
        };
        if lt != rt {
            return Err(format!(
                "`join.on` compares {l} and {r}, which differ in type"
            ));
        }
        on.push((l, r));
    }
    // Ids repeat between the feeds of a shared source, so rows only match
    // within one feed.
    let same_feed = on.iter().any(|(l, r)| l == "feed" && r == "feed");
    if left.shared() && !same_feed {
        return Err(
            "sources filled by several feeds must be joined on `feed: feed` as well".into(),
        );
    }
    let one = on.iter().any(|(_, r)| right.is_doc_id(r)) && (same_feed || !right.shared());
    let join = Join {
        source: right.id.clone(),
        kind,
        on,
        one,
    };
    let right_fields = right.fields.iter().map(|f| Field {
        name: join.field_name(&f.name),
        ..f.clone()
    });
    let input = Source {
        id: format!("{view}__joined"),
        // Rows of a shared source are told apart by their feed.
        feeds: left.feeds.clone(),
        filter: None,
        fields: left.fields.iter().cloned().chain(right_fields).collect(),
    };
    Ok((join, input))
}

fn view(raw: RawView, sources: &[Source], sinks: &[&str]) -> Result<View, String> {
    let left = sources
        .iter()
        .find(|s| s.id == raw.from)
        .ok_or("`from` is not a known source")?;
    let (join, joined) = match raw.join {
        Some(j) => {
            let (join, input) = join_input(&raw.name, left, j, sources)?;
            (Some(join), Some(input))
        }
        None => (None, None),
    };
    let feed = joined.as_ref().unwrap_or(left);
    let targets = match raw.sinks {
        Some(ids) => {
            if let Some(unknown) = ids.iter().find(|id| !sinks.contains(&id.as_str())) {
                return Err(format!("unknown sink {unknown}"));
            }
            ids
        }
        None => sinks.iter().map(|s| s.to_string()).collect(),
    };

    let kind = match (raw.group_by, raw.aggregates) {
        (None, None) => {
            let known: Vec<String> = feed.fields.iter().map(|f| f.name.clone()).collect();
            let mut columns = raw.fields.unwrap_or_else(|| known.clone());
            if let Some(unknown) = columns.iter().find(|c| !known.contains(c)) {
                return Err(format!("unknown field {unknown}"));
            }
            // Rows of a shared source are told apart by their feed.
            if feed.shared() && !columns.iter().any(|c| c == "feed") {
                columns.insert(0, "feed".into());
            }
            identifiers("column", columns.iter())?;
            let key = raw.key.unwrap_or_default();
            if key.is_empty() || key.iter().any(|k| !columns.contains(k)) {
                return Err("`key` must name one or more of the view's columns".into());
            }
            if feed.shared() && !key.iter().any(|k| k == "feed") {
                return Err(format!(
                    "`key` must include `feed`, as ids can repeat between the feeds that fill {}",
                    feed.id
                ));
            }
            if let Some(join) = &join {
                let on_the_right: Vec<&String> =
                    key.iter().filter(|k| left.field(k).is_none()).collect();
                if !join.one && on_the_right.is_empty() {
                    return Err(format!(
                        "a row can match several rows of {0}, so `key` needs one of its fields \
                         (as `{0}__<field>`), or join on {0}'s `_id`",
                        join.source
                    ));
                }
                // A left row with no match has nothing there, shown as an empty string.
                for k in on_the_right.iter().filter(|_| join.kind == JoinKind::Left) {
                    if feed.field(k).is_some_and(|f| f.ty != ColumnType::Text) {
                        return Err(format!(
                            "with a left join, a key column from the right source must be \
                             text, and {k} is not"
                        ));
                    }
                }
            }
            ViewKind::Copy { columns, key }
        }
        (Some(group_by), Some(aggregates)) => {
            if raw.key.is_some() || raw.fields.is_some() {
                return Err("`key` and `fields` do not apply to aggregate views".into());
            }
            if group_by.is_empty() || aggregates.is_empty() {
                return Err("`group_by` and `aggregates` must not be empty".into());
            }
            let names = group_by.iter().map(|g| &g.name);
            identifiers("column", names.chain(aggregates.iter().map(|a| &a.name)))?;
            let group_by = group_by
                .into_iter()
                .map(|g| {
                    let ty = g
                        .r#type
                        .as_deref()
                        .map_or(Ok(ColumnType::Text), column_type)?;
                    Ok(GroupKey {
                        name: g.name,
                        expr: g.expr,
                        ty,
                    })
                })
                .collect::<Result<_, String>>()?;
            let aggregates = aggregates
                .into_iter()
                .map(|a| {
                    let given = [
                        a.count.map(Function::Count),
                        a.sum.map(Function::Sum),
                        a.min.map(Function::Min),
                        a.max.map(Function::Max),
                        a.count_distinct.map(Function::CountDistinct),
                        a.avg.map(Function::Avg),
                    ];
                    let mut given = given.into_iter().flatten();
                    let function = match (given.next(), given.next()) {
                        (Some(function), None) => function,
                        _ => {
                            return Err(format!(
                                "{} needs exactly one of `count`, `sum`, `min`, `max`, `count_distinct` or `avg`",
                                a.name
                            ))
                        }
                    };
                    let numeric = !matches!(function, Function::Min(_) | Function::Max(_));
                    let ty = match (&a.r#type, &function) {
                        (Some(name), _) => column_type(name)?,
                        // The smallest of a column has that column's type.
                        (None, Function::Min(_) | Function::Max(_)) => {
                            return Err(format!("{} needs a `type`", a.name))
                        }
                        (None, Function::Count(_) | Function::CountDistinct(_)) => ColumnType::Integer,
                        (None, _) => ColumnType::Real,
                    };
                    if numeric && !matches!(ty, ColumnType::Integer | ColumnType::Real) {
                        return Err(format!("{} must be integer or real", a.name));
                    }
                    Ok(Aggregate {
                        name: a.name,
                        function,
                        filter: a.filter,
                        ty,
                    })
                })
                .collect::<Result<_, String>>()?;
            ViewKind::Aggregate {
                group_by,
                aggregates,
            }
        }
        _ => return Err("`group_by` and `aggregates` go together".into()),
    };
    if join.is_some() {
        if let ViewKind::Aggregate { aggregates, .. } = &kind {
            if aggregates
                .iter()
                .any(|a| matches!(a.function, Function::Min(_) | Function::Max(_)))
            {
                return Err("`min` and `max` are not supported over a join".into());
            }
        }
    }
    Ok(View {
        name: raw.name,
        source: raw.from,
        join,
        input: feed.clone(),
        sinks: targets,
        kind,
    })
}

/// Names are spliced into SQL, and a leading `_` is reserved for the engine.
fn identifiers<'a>(what: &str, names: impl Iterator<Item = &'a String>) -> Result<(), String> {
    let mut seen = HashSet::new();
    for name in names {
        let valid = name.starts_with(|c: char| c.is_ascii_alphabetic())
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !valid {
            return Err(format!("invalid {what} name {name:?}"));
        }
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(format!("duplicate {what} name {name:?}"));
        }
    }
    Ok(())
}
