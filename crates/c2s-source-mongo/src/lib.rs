//! Reads changes, with their documents, from a MongoDB collection.
//!
//! The collection is followed through a change stream, which needs a replica
//! set or a sharded cluster. A collection that already holds documents is read
//! from the front by `_id`, next to the change stream.
//!
//! MongoDB documents have no revisions. A change gets the cluster time it was
//! made at in place of one, which is what the engine needs to tell a newer
//! version of a document from an older one.

use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use c2s_core::{Batch, Connection, DocChange, Secret, Status};
use c2s_source::Timing;
use futures::TryStreamExt;
use log::{error, warn};
use mongodb::bson::{doc, Bson, Document, Timestamp};
use mongodb::change_stream::event::{ChangeStreamEvent, OperationType, ResumeToken};
use mongodb::options::{ClientOptions, FullDocumentType, Tls, TlsOptions};
use mongodb::Client;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// How long to wait for more changes once some have come.
const DRAIN: std::time::Duration = std::time::Duration::from_millis(50);

pub mod convert;
pub mod filter;

#[derive(Debug)]
pub enum Error {
    /// The server did not answer, or answered with an error.
    Mongo(String),
    /// The server answered with something this reader cannot use.
    Data(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Mongo(m) => write!(f, "mongodb: {m}"),
            Error::Data(m) => write!(f, "unexpected answer: {m}"),
        }
    }
}

impl std::error::Error for Error {}

/// Where a change stream starts: at a time, for a feed that was never read,
/// or after the last change that was applied.
enum Position {
    At(u64),
    After(ResumeToken),
}

impl Position {
    fn parse(text: &str) -> Result<Self, Error> {
        let bad = |why: String| {
            Error::Data(format!(
                "position {text:?} is not one of this reader's: {why}"
            ))
        };
        let value: serde_json::Value =
            serde_json::from_str(text).map_err(|e| bad(e.to_string()))?;
        if let Some(at) = value.get("at").and_then(|a| a.as_u64()) {
            return Ok(Position::At(at));
        }
        if value.get("_data").is_none() {
            return Err(bad("it is neither a time nor a resume token".into()));
        }
        serde_json::from_value(value)
            .map(Position::After)
            .map_err(|e| bad(e.to_string()))
    }

    fn encode(&self) -> String {
        match self {
            Position::At(at) => serde_json::json!({ "at": at }).to_string(),
            Position::After(token) => serde_json::to_string(token).expect("a token is JSON"),
        }
    }
}

fn timestamp(at: u64) -> Timestamp {
    Timestamp {
        time: (at >> 32) as u32,
        increment: at as u32,
    }
}

fn stamp(time: Timestamp) -> u64 {
    (u64::from(time.time) << 32) | u64::from(time.increment)
}

pub struct MongoSource {
    client: Mutex<Client>,
    /// Where the address and credentials come from, to read them again after
    /// a failure, in case they were rotated.
    connection: Connection,
    database: String,
    collection: String,
    /// The filter, for reading the collection.
    filter: Document,
    /// The same filter as a stage of the change stream.
    stage: Document,
    limit: u32,
    timing: Timing,
    ids: convert::IdKinds,
    /// Where to tell how the feed is doing, and under what name.
    report: Option<(Arc<Status>, String)>,
}

impl fmt::Debug for MongoSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MongoSource")
            .field("database", &self.database)
            .field("collection", &self.collection)
            .finish()
    }
}

/// `message` without the secrets that may have been echoed in it.
fn scrub(message: String, secrets: &[Option<&Secret>]) -> String {
    secrets
        .iter()
        .flatten()
        .map(|s| s.expose())
        .filter(|s| !s.is_empty())
        .fold(message, |m, s| m.replace(s, "***"))
}

async fn client(connection: &Connection) -> Result<Client, Error> {
    let resolved = connection.endpoint.read().map_err(Error::Data)?;
    let secrets = [
        Some(&resolved.url),
        resolved.user.as_ref(),
        resolved.password.as_ref(),
    ];
    let fail = |e: mongodb::error::Error| Error::Mongo(scrub(e.to_string(), &secrets));
    let mut options = ClientOptions::parse(resolved.url.expose())
        .await
        .map_err(fail)?;
    options.app_name = Some("c2s".into());
    if resolved.user.is_some() || resolved.password.is_some() {
        let mut credential = options.credential.take().unwrap_or_default();
        if let Some(user) = &resolved.user {
            credential.username = Some(user.expose().to_string());
        }
        if let Some(password) = &resolved.password {
            credential.password = Some(password.expose().to_string());
        }
        options.credential = Some(credential);
    }
    if let Some(ca) = &connection.tls.ca_file {
        let mut tls = match options.tls.take() {
            Some(Tls::Enabled(own)) => own,
            _ => TlsOptions::default(),
        };
        tls.ca_file_path = Some(PathBuf::from(ca));
        options.tls = Some(Tls::Enabled(tls));
    }
    Client::with_options(options).map_err(fail)
}

fn document(value: serde_json::Value) -> Result<Document, Error> {
    match Bson::try_from(value).map_err(|e| Error::Data(e.to_string()))? {
        Bson::Document(d) => Ok(d),
        _ => Err(Error::Data("a selector must be a JSON object".into())),
    }
}

impl MongoSource {
    /// `selector` is a query filter as JSON, such as `{"type": "order"}`.
    /// The address and credentials come from `connection`.
    pub async fn connect(
        connection: &Connection,
        database: &str,
        collection: &str,
        selector: &str,
    ) -> Result<Self, Error> {
        let wanted: serde_json::Value = serde_json::from_str(selector)
            .map_err(|e| Error::Data(format!("selector is not valid JSON: {e}")))?;
        let stage = filter::for_stream(&wanted).map_err(Error::Data)?;
        let source = Self {
            client: Mutex::new(client(connection).await?),
            connection: connection.clone(),
            database: database.to_string(),
            collection: collection.to_string(),
            filter: document(wanted)?,
            stage: doc! { "$match": document(stage)? },
            limit: 256,
            timing: Timing::default(),
            ids: convert::IdKinds::default(),
            report: None,
        };
        source.learn_id_kind().await?;
        Ok(source)
    }

    /// Looks at the ids the collection has now. Each reader checks the ids it
    /// sees against the first kind, but the initial read and the stream see
    /// different documents, and a restart forgets. So every reader starts out
    /// knowing the kind of what is stored, and a collection that already mixes
    /// kinds is refused before anything is read.
    async fn learn_id_kind(&self) -> Result<(), Error> {
        let mongo = |e: mongodb::error::Error| Error::Mongo(e.to_string());
        let first = self
            .collection()
            .find_one(self.filter.clone())
            .sort(doc! { "_id": 1 })
            .projection(doc! { "_id": 1 })
            .await
            .map_err(mongo)?;
        let Some(id) = first.as_ref().and_then(|d| d.get("_id")) else {
            return Ok(());
        };
        self.ids.check(id).map_err(Error::Data)?;
        let Some(types) = convert::id_types(id) else {
            return Ok(());
        };
        let other =
            doc! { "$and": [self.filter.clone(), { "_id": { "$not": { "$type": types } } }] };
        let found = self
            .collection()
            .find_one(other)
            .projection(doc! { "_id": 1 })
            .await
            .map_err(mongo)?;
        if let Some(id) = found.as_ref().and_then(|d| d.get("_id")) {
            self.ids.check(id).map_err(Error::Data)?;
        }
        Ok(())
    }

    /// The most changes returned by one request.
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = limit;
        self
    }

    pub fn timing(mut self, timing: Timing) -> Self {
        self.timing = timing;
        self
    }

    /// Has the reader tell `status` how the feed `feed` is doing.
    pub fn report(mut self, status: Arc<Status>, feed: &str) -> Self {
        self.report = Some((status, feed.to_string()));
        self
    }

    fn answered(&self) {
        if let Some((status, feed)) = &self.report {
            status.feed_polled(feed, None);
        }
    }

    fn failed(&self) {
        if let Some((status, feed)) = &self.report {
            status.feed_failed(feed);
        }
    }

    /// Reads the address and credentials again. If that fails the old ones stay.
    async fn reload(&self) {
        match client(&self.connection).await {
            Ok(fresh) => *self.client.lock().unwrap() = fresh,
            Err(e) => warn!("cannot read the connection again, keeping the old one: {e}"),
        }
    }

    fn collection(&self) -> mongodb::Collection<Document> {
        let client = self.client.lock().unwrap().clone();
        client.database(&self.database).collection(&self.collection)
    }

    /// Where to start following a collection that was never read: now. What
    /// the collection holds already is read by a job of its own, from the front.
    pub async fn first_position(&self) -> Result<String, Error> {
        let client = self.client.lock().unwrap().clone();
        let answer = client
            .database(&self.database)
            .run_command(doc! { "ping": 1 })
            .await
            .map_err(|e| Error::Mongo(e.to_string()))?;
        let time = answer.get_timestamp("operationTime").map_err(|_| {
            Error::Data("the server gave no cluster time: change streams need a replica set".into())
        })?;
        Ok(Position::At(stamp(time)).encode())
    }

    /// Waits for changes after `since`. Returns an empty batch, with the
    /// position to continue from, if none arrive before the timeout.
    pub async fn changes(&self, since: &str) -> Result<Batch, Error> {
        let wait = self.timing.longpoll;
        let collection = self.collection();
        let watch = collection
            .watch()
            .pipeline([self.stage.clone()])
            .full_document(FullDocumentType::UpdateLookup)
            .max_await_time(wait)
            .batch_size(self.limit);
        let watch = match Position::parse(since)? {
            Position::At(at) => watch.start_at_operation_time(timestamp(at)),
            Position::After(token) => watch.resume_after(token),
        };
        let mut stream = watch.await.map_err(|e| Error::Mongo(e.to_string()))?;
        let fail = |e: mongodb::error::Error| Error::Mongo(e.to_string());
        let mut changes = vec![];
        // Opening the stream answers with a first batch, which may hold
        // changes or be empty. The request after it is the one the server holds
        // for up to `wait`, and answers at once when there is something.
        let mut event = None;
        for _ in 0..2 {
            event = stream.next_if_any().await.map_err(fail)?;
            if event.is_some() {
                break;
            }
        }
        let Some(first) = event.take() else {
            // Nothing came. The stream says how far it has looked.
            let seq = stream
                .resume_token()
                .map_or_else(|| since.to_string(), |t| Position::After(t).encode());
            self.answered();
            return Ok(Batch { seq, changes });
        };
        // What the stream sent in the same answer comes without another request.
        // Asking for more would hold this batch back for up to `wait`, so the
        // next request is given a moment only. A request that was given up
        // leaves the stream unusable, which is why the position is the one
        // the last change carries.
        let mut last = first.id.clone();
        changes.extend(change(first, &self.ids)?);
        let mut seen = 1;
        while seen < self.limit {
            let more = tokio::time::timeout(DRAIN, stream.next_if_any()).await;
            let Ok(Ok(Some(next))) = more else {
                break;
            };
            last = next.id.clone();
            changes.extend(change(next, &self.ids)?);
            seen += 1;
        }
        self.answered();
        Ok(Batch {
            seq: Position::After(last).encode(),
            changes,
        })
    }

    /// Reads the documents after `after`, in `_id` order. `"0"` is the front.
    async fn scan(&self, after: &str) -> Result<Batch, Error> {
        let filter = match after {
            "0" => self.filter.clone(),
            _ => {
                let last: serde_json::Value = serde_json::from_str(after)
                    .map_err(|e| Error::Data(format!("position {after:?} is not an id: {e}")))?;
                let last = Bson::try_from(last).map_err(|e| Error::Data(e.to_string()))?;
                doc! { "$and": [self.filter.clone(), { "_id": { "$gt": last } }] }
            }
        };
        let cursor = self
            .collection()
            .find(filter)
            .sort(doc! { "_id": 1 })
            .limit(i64::from(self.limit))
            .await
            .map_err(|e| Error::Mongo(e.to_string()))?;
        let found: Vec<Document> = cursor
            .try_collect()
            .await
            .map_err(|e| Error::Mongo(e.to_string()))?;
        let seq = found.last().and_then(|d| d.get("_id")).map_or_else(
            || after.to_string(),
            |id| id.clone().into_canonical_extjson().to_string(),
        );
        let changes = found
            .into_iter()
            .map(|doc| read(doc, &self.ids))
            .collect::<Result<_, _>>()?;
        self.answered();
        Ok(Batch { seq, changes })
    }

    /// Reads the collection from after `since` up to where it ends now, in
    /// the background, up to `ahead` batches before the consumer takes them.
    /// The channel closes at the end. Failed requests are retried forever.
    pub fn spawn_to_end(
        self,
        since: String,
        ahead: usize,
    ) -> (mpsc::Receiver<Batch>, JoinHandle<()>) {
        let (sender, receiver) = mpsc::channel(ahead.max(1));
        let task = tokio::spawn(async move {
            let mut since = since;
            let mut backoff = self.timing.retry_initial;
            loop {
                match self.scan(&since).await {
                    Ok(batch) if batch.changes.is_empty() => return,
                    Ok(batch) => {
                        backoff = self.timing.retry_initial;
                        since = batch.seq.clone();
                        if sender.send(batch).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        self.failed();
                        warn!("reading the collection failed, retrying in {backoff:?}: {err}");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(self.timing.retry_max);
                        self.reload().await;
                    }
                }
            }
        });
        (receiver, task)
    }

    /// Follows the change stream in the background, up to `ahead` batches
    /// before the consumer takes them, starting after `since`. Failed requests
    /// are retried forever. The task ends when the receiver is dropped.
    pub fn spawn(self, since: String, ahead: usize) -> (mpsc::Receiver<Batch>, JoinHandle<()>) {
        let (sender, receiver) = mpsc::channel(ahead.max(1));
        let task = tokio::spawn(async move {
            let mut since = since;
            let mut backoff = self.timing.retry_initial;
            while !sender.is_closed() {
                let started = Instant::now();
                match self.changes(&since).await {
                    Ok(batch) => {
                        backoff = self.timing.retry_initial;
                        since = batch.seq.clone();
                        if batch.changes.is_empty() {
                            let spent = started.elapsed();
                            if spent < self.timing.idle_gap {
                                tokio::time::sleep(self.timing.idle_gap - spent).await;
                            }
                        } else if sender.send(batch).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        self.failed();
                        warn!("change stream failed, retrying in {backoff:?}: {err}");
                        tokio::time::sleep(backoff).await;
                        self.reload().await;
                        backoff = (backoff * 2).min(self.timing.retry_max);
                    }
                }
            }
            error!("change reader stopped: nobody is listening");
        });
        (receiver, task)
    }
}

/// A document that was read from the collection.
fn read(doc: Document, kinds: &convert::IdKinds) -> Result<DocChange, Error> {
    let id = doc
        .get("_id")
        .ok_or_else(|| Error::Data("a document has no _id".into()))?;
    kinds.check(id).map_err(Error::Data)?;
    Ok(DocChange {
        id: convert::id_text(id),
        rev: "0-read".into(),
        deleted: false,
        doc: serde_json::Value::Object(convert::object(&doc)),
    })
}

/// A change from the stream. A change with nothing to keep gives `None`.
fn change(
    event: ChangeStreamEvent<Document>,
    kinds: &convert::IdKinds,
) -> Result<Option<DocChange>, Error> {
    let at = event.cluster_time.map_or(0, stamp);
    let rev = format!("{at}-m");
    match event.operation_type {
        OperationType::Insert | OperationType::Update | OperationType::Replace => {
            // A document deleted since it changed has no body now. Its
            // deletion is next in the stream.
            let Some(doc) = event.full_document else {
                return Ok(None);
            };
            let mut change = read(doc, kinds)?;
            change.rev = rev;
            Ok(Some(change))
        }
        OperationType::Delete => {
            let id = event
                .document_key
                .as_ref()
                .and_then(|key| key.get("_id"))
                .ok_or_else(|| Error::Data("a deletion has no document key".into()))?;
            // The stream sends every deletion, whatever the selector says. One
            // of another kind than the stored ids cannot be a document that was
            // stored, so it is left out, not refused.
            if !kinds.agrees(id) {
                return Ok(None);
            }
            let id = convert::id_text(id);
            Ok(Some(DocChange {
                doc: serde_json::json!({ "_id": id, "_deleted": true }),
                id,
                rev,
                deleted: true,
            }))
        }
        other => Err(Error::Data(format!(
            "the collection changed under the feed ({other:?}). Restart c2s once it is back"
        ))),
    }
}

#[cfg(test)]
mod live;
#[cfg(test)]
mod tests;
