//! Reads changes, with their documents, from a CouchDB `_changes` feed.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use c2s_core::{Batch, Connection, DocChange, Resolved, Status, TlsFiles};
use log::{error, warn};
use percent_encoding::percent_decode_str;
use reqwest::{Client, Url};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

#[derive(Debug)]
pub enum SourceError {
    /// The request did not get an answer.
    Http(String),
    /// CouchDB answered with an error.
    Status { code: u16, detail: String },
    /// The answer was not a changes feed.
    Decode(String),
}

impl fmt::Display for SourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SourceError::Http(m) => write!(f, "request failed: {m}"),
            SourceError::Status { code, detail } => write!(f, "couchdb answered {code}: {detail}"),
            SourceError::Decode(m) => write!(f, "unexpected answer: {m}"),
        }
    }
}

impl std::error::Error for SourceError {}

#[derive(Clone, Debug)]
pub struct Timing {
    /// How long CouchDB holds a request open waiting for changes.
    pub longpoll: Duration,
    /// Shortest time between requests that found nothing.
    pub idle_gap: Duration,
    /// Pause after a failed request; doubles on each failure up to `retry_max`.
    pub retry_initial: Duration,
    pub retry_max: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            longpoll: Duration::from_secs(30),
            idle_gap: Duration::from_secs(1),
            retry_initial: Duration::from_secs(1),
            retry_max: Duration::from_secs(60),
        }
    }
}

/// Where to send requests, and as whom.
struct Target {
    url: Url,
    /// Kept out of the URL so that it never shows up in errors or logs.
    credentials: Option<(String, String)>,
}

impl Target {
    /// The user and password may be in the address, or given apart from it,
    /// but not both ways.
    fn new(resolved: &Resolved) -> Result<Self, SourceError> {
        let bad = |what: &str| SourceError::Http(format!("bad connection string: {what}"));
        let mut url = Url::parse(resolved.url.expose()).map_err(|e| bad(&e.to_string()))?;
        let decode = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
        let in_url = (url.username() != "").then(|| decode(url.username()));
        let password_in_url = url.password().map(decode);
        let _ = url.set_username("");
        let _ = url.set_password(None);
        url.path_segments_mut()
            .map_err(|_| bad("it needs a database path"))?
            .pop_if_empty()
            .push("_changes");

        let apart = |secret: &Option<c2s_core::Secret>| secret.as_ref().map(|s| s.expose().into());
        if in_url.is_some() && resolved.user.is_some() {
            return Err(bad("the address has a user, and so does the user setting"));
        }
        if password_in_url.is_some() && resolved.password.is_some() {
            return Err(bad(
                "the address has a password, and so does the password setting",
            ));
        }
        let user: Option<String> = in_url.or_else(|| apart(&resolved.user));
        let password: Option<String> = password_in_url.or_else(|| apart(&resolved.password));
        let credentials = match (user, password) {
            (Some(user), password) => Some((user, password.unwrap_or_default())),
            (None, Some(_)) => return Err(bad("a password needs a user")),
            (None, None) => None,
        };
        Ok(Self { url, credentials })
    }
}

pub struct CouchSource {
    http: Client,
    target: std::sync::Mutex<Target>,
    /// Where the address and credentials come from, to read them again after
    /// a failure, in case they were rotated.
    connection: Option<Connection>,
    selector: String,
    limit: u32,
    timing: Timing,
    /// Where to tell how the feed is doing, and under what name.
    report: Option<(Arc<Status>, String)>,
}

/// Shows the address without credentials.
impl fmt::Debug for CouchSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let target = self.target.lock().unwrap();
        f.debug_struct("CouchSource")
            .field("url", &target.url.as_str())
            .field("authenticated", &target.credentials.is_some())
            .finish()
    }
}

fn client(tls: &TlsFiles) -> Result<Client, SourceError> {
    let fail = |e: String| SourceError::Http(format!("tls: {e}"));
    let mut builder = Client::builder();
    if let Some(pem) = tls.ca().map_err(fail)? {
        let certificate = reqwest::Certificate::from_pem(&pem)
            .map_err(|_| fail("`ca_file` is not a PEM certificate".into()))?;
        builder = builder.add_root_certificate(certificate);
    }
    if let Some((cert, key)) = tls.identity().map_err(fail)? {
        let identity = reqwest::Identity::from_pkcs8_pem(&cert, &key)
            .map_err(|_| fail("the client certificate and key are not usable PEM".into()))?;
        builder = builder.identity(identity);
    }
    builder
        .build()
        .map_err(|e| fail(e.without_url().to_string()))
}

impl CouchSource {
    /// `conn_str` is the database URL, such as `https://user:pass@host:5984/db`.
    /// `selector` is the JSON body of the `_selector` filter.
    pub fn new(conn_str: &str, selector: &str) -> Result<Self, SourceError> {
        let resolved = Resolved {
            url: c2s_core::Secret::new(conn_str),
            user: None,
            password: None,
        };
        Ok(Self {
            http: Client::new(),
            target: Target::new(&resolved)?.into(),
            connection: None,
            selector: selector.to_string(),
            limit: 256,
            timing: Timing::default(),
            report: None,
        })
    }

    /// Reads the address and credentials from where `connection` says. They
    /// are read again after each failed request, so that a password that was
    /// changed is picked up without a restart.
    pub fn connect(connection: &Connection, selector: &str) -> Result<Self, SourceError> {
        let resolved = connection
            .endpoint
            .read()
            .map_err(|e| SourceError::Http(e.to_string()))?;
        Ok(Self {
            http: client(&connection.tls)?,
            target: Target::new(&resolved)?.into(),
            connection: Some(connection.clone()),
            selector: selector.to_string(),
            limit: 256,
            timing: Timing::default(),
            report: None,
        })
    }

    /// Takes the address and credentials from their source again. If that
    /// fails the old ones stay.
    fn reload(&self) {
        let Some(connection) = &self.connection else {
            return;
        };
        let read = connection
            .endpoint
            .read()
            .map_err(|e| SourceError::Http(e.to_string()))
            .and_then(|resolved| Target::new(&resolved));
        match read {
            Ok(target) => *self.target.lock().unwrap() = target,
            Err(error) => warn!("cannot read the connection again, keeping the old one: {error}"),
        }
    }

    /// Has the reader tell `status` how the feed `feed` is doing: when it was
    /// last answered, how many changes are left, and when a request fails.
    pub fn report(mut self, status: Arc<Status>, feed: &str) -> Self {
        self.report = Some((status, feed.to_string()));
        self
    }

    fn answered(&self, pending: Option<u64>) {
        if let Some((status, feed)) = &self.report {
            status.feed_polled(feed, pending);
        }
    }

    fn failed(&self) {
        if let Some((status, feed)) = &self.report {
            status.feed_failed(feed);
        }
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

    /// Waits for changes after `since`. Returns an empty batch, with the
    /// position to continue from, if none arrive before the timeout.
    pub async fn changes(&self, since: &str) -> Result<Batch, SourceError> {
        self.fetch(since, self.timing.longpoll).await
    }

    /// Asks for the changes after `since`, and waits up to `wait` for some
    /// to come. With no wait it answers at once.
    async fn fetch(&self, since: &str, wait: Duration) -> Result<Batch, SourceError> {
        let (mut url, credentials) = {
            let target = self.target.lock().unwrap();
            (target.url.clone(), target.credentials.clone())
        };
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("filter", "_selector")
                .append_pair("include_docs", "true");
            if wait.is_zero() {
                query.append_pair("feed", "normal");
            } else {
                query
                    .append_pair("feed", "longpoll")
                    .append_pair("timeout", &wait.as_millis().to_string());
            }
            query
                .append_pair("limit", &self.limit.to_string())
                .append_pair("since", since);
        }

        let mut request = self
            .http
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .timeout(wait + Duration::from_secs(30))
            .body(self.selector.clone());
        if let Some((user, password)) = &credentials {
            request = request.basic_auth(user, Some(password));
        }

        let response = request
            .send()
            .await
            .map_err(|e| SourceError::Http(describe(e)))?;
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map_err(|e| SourceError::Http(describe(e)))?;
        if !status.is_success() {
            return Err(SourceError::Status {
                code: status.as_u16(),
                detail: error_detail(&body),
            });
        }
        let (batch, pending) = parse_with_pending(&body)?;
        self.answered(pending);
        Ok(batch)
    }

    /// Reads the changes after `since` up to where the feed ends now, in the
    /// background, up to `ahead` batches before the consumer takes them. The
    /// channel closes at the end, and changes made later are left to
    /// whoever follows the feed. Failed requests are retried forever.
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
                match self.fetch(&since, Duration::ZERO).await {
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
                        warn!("changes request failed, retrying in {backoff:?}: {err}");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(self.timing.retry_max);
                        self.reload();
                    }
                }
            }
        });
        (receiver, task)
    }

    /// Reads changes in the background, up to `ahead` batches before the
    /// consumer takes them, starting after `since`. Failed requests are retried
    /// forever. The task ends when the receiver is dropped.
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
                            // A server that ignores the timeout must not be hammered.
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
                        warn!("changes request failed, retrying in {backoff:?}: {err}");
                        tokio::time::sleep(backoff).await;
                        self.reload();
                        backoff = (backoff * 2).min(self.timing.retry_max);
                    }
                }
            }
            error!("changes reader stopped: nobody is listening");
        });
        (receiver, task)
    }
}

/// A failed request, with the cause behind it, such as an untrusted
/// certificate. The address, which could hold a password, is left out.
fn describe(error: reqwest::Error) -> String {
    let causes = std::iter::successors(std::error::Error::source(&error), |e| e.source())
        .map(|e| e.to_string())
        .collect::<Vec<_>>();
    let head = error.without_url().to_string();
    std::iter::once(head)
        .chain(causes)
        .collect::<Vec<_>>()
        .join(": ")
}

/// CouchDB errors look like `{"error": "unauthorized", "reason": "..."}`.
fn error_detail(body: &[u8]) -> String {
    #[derive(Deserialize)]
    struct Couch {
        error: Option<String>,
        reason: Option<String>,
    }
    if let Ok(Couch {
        error: Some(error),
        reason,
    }) = serde_json::from_slice(body)
    {
        return match reason {
            Some(reason) => format!("{error}: {reason}"),
            None => error,
        };
    }
    let text = String::from_utf8_lossy(body);
    text.chars().take(200).collect()
}

/// CouchDB 2 and later use strings for sequences; older versions use numbers.
#[derive(Deserialize)]
#[serde(untagged)]
enum Seq {
    Text(String),
    Number(i64),
}

#[derive(Deserialize)]
struct Feed {
    last_seq: Seq,
    results: Vec<Row>,
    /// How many changes are left after these, when CouchDB says.
    pending: Option<u64>,
}

#[derive(Deserialize)]
struct Row {
    id: String,
    #[serde(default)]
    changes: Vec<Rev>,
    #[serde(default)]
    deleted: bool,
    doc: Option<Value>,
}

#[derive(Deserialize)]
struct Rev {
    rev: String,
}

fn parse_with_pending(body: &[u8]) -> Result<(Batch, Option<u64>), SourceError> {
    let decode = |m: String| SourceError::Decode(m);
    let feed: Feed = serde_json::from_slice(body).map_err(|e| decode(e.to_string()))?;
    let pending = feed.pending;
    let changes = feed
        .results
        .into_iter()
        .map(|row| {
            let doc = row
                .doc
                .filter(Value::is_object)
                .ok_or_else(|| decode(format!("change {} has no document", row.id)))?;
            // The document may be newer than the change that announced it.
            let rev = doc["_rev"]
                .as_str()
                .map(str::to_string)
                .or_else(|| row.changes.first().map(|c| c.rev.clone()))
                .ok_or_else(|| decode(format!("change {} has no revision", row.id)))?;
            let deleted = row.deleted || doc["_deleted"].as_bool() == Some(true);
            Ok(DocChange {
                id: row.id,
                rev,
                deleted,
                doc,
            })
        })
        .collect::<Result<_, SourceError>>()?;
    let seq = match feed.last_seq {
        Seq::Text(s) => s,
        Seq::Number(n) => n.to_string(),
    };
    Ok((Batch { seq, changes }, pending))
}

#[cfg(test)]
mod tests;
