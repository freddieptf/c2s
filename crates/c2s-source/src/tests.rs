use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use reqwest::Url;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

#[derive(Clone, Debug)]
struct Request {
    method: String,
    path: String,
    query: HashMap<String, String>,
    authorization: Option<String>,
    body: String,
}

/// A CouchDB stand-in: answers with queued replies, then with "no changes".
struct FakeCouch {
    addr: SocketAddr,
    replies: Arc<Mutex<VecDeque<(u16, String)>>>,
    requests: Arc<Mutex<Vec<Request>>>,
}

impl FakeCouch {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let replies: Arc<Mutex<VecDeque<(u16, String)>>> = Default::default();
        let requests: Arc<Mutex<Vec<Request>>> = Default::default();
        let (r, q) = (replies.clone(), requests.clone());
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (replies, requests) = (r.clone(), q.clone());
                tokio::spawn(async move {
                    let request = read_request(&mut socket).await;
                    let since = request.query.get("since").cloned().unwrap_or_default();
                    requests.lock().unwrap().push(request);
                    let (status, body) = replies.lock().unwrap().pop_front().unwrap_or_else(|| {
                        (200, json!({"results": [], "last_seq": since}).to_string())
                    });
                    let head = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = socket.write_all(head.as_bytes()).await;
                    let _ = socket.write_all(body.as_bytes()).await;
                });
            }
        });
        Self {
            addr,
            replies,
            requests,
        }
    }

    fn url(&self, userinfo: &str) -> String {
        format!("http://{userinfo}{}/db", self.addr)
    }

    fn reply(&self, status: u16, body: serde_json::Value) {
        self.replies
            .lock()
            .unwrap()
            .push_back((status, body.to_string()));
    }

    fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    /// Waits until at least `n` requests have arrived.
    async fn requests_at_least(&self, n: usize) -> Vec<Request> {
        for _ in 0..500 {
            if self.requests().len() >= n {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.requests()
    }
}

async fn read_request(socket: &mut tokio::net::TcpStream) -> Request {
    let mut data = Vec::new();
    let mut chunk = [0u8; 4096];
    let (head_end, length) = loop {
        let n = socket.read(&mut chunk).await.unwrap();
        data.extend_from_slice(&chunk[..n]);
        if let Some(end) = data.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&data[..end]).to_lowercase();
            let length = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .map_or(0, |v| v.trim().parse().unwrap());
            break (end + 4, length);
        }
    };
    while data.len() < head_end + length {
        let n = socket.read(&mut chunk).await.unwrap();
        data.extend_from_slice(&chunk[..n]);
    }
    let head = String::from_utf8_lossy(&data[..head_end]).to_string();
    let mut lines = head.lines();
    let mut first = lines.next().unwrap().split(' ');
    let (method, target) = (first.next().unwrap(), first.next().unwrap());
    let url = Url::parse(&format!("http://fake{target}")).unwrap();
    Request {
        method: method.to_string(),
        path: url.path().to_string(),
        query: url
            .query_pairs()
            .map(|(k, v)| (k.into(), v.into()))
            .collect(),
        authorization: lines.find_map(|l| {
            let (name, value) = l.split_once(':')?;
            name.eq_ignore_ascii_case("authorization")
                .then(|| value.trim().to_string())
        }),
        body: String::from_utf8_lossy(&data[head_end..head_end + length]).to_string(),
    }
}

fn row(id: &str, rev: &str) -> serde_json::Value {
    json!({"id": id, "seq": "x", "changes": [{"rev": rev}],
           "doc": {"_id": id, "_rev": rev, "type": "item"}})
}

fn fast() -> Timing {
    Timing {
        longpoll: Duration::from_secs(5),
        idle_gap: Duration::from_millis(10),
        retry_initial: Duration::from_millis(10),
        retry_max: Duration::from_millis(40),
    }
}

const SELECTOR: &str = r#"{"selector": {"type": "item"}}"#;

#[tokio::test]
async fn asks_for_documents_with_the_changes() {
    let couch = FakeCouch::start().await;
    couch.reply(200, json!({"results": [], "last_seq": "7-b"}));
    let source = CouchSource::new(&couch.url("admin:s3cret@"), SELECTOR)
        .unwrap()
        .limit(50);
    source.changes("3-a").await.unwrap();

    let request = &couch.requests()[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/db/_changes");
    assert_eq!(request.query["filter"], "_selector");
    assert_eq!(request.query["include_docs"], "true");
    assert_eq!(request.query["feed"], "longpoll");
    assert_eq!(request.query["since"], "3-a");
    assert_eq!(request.query["limit"], "50");
    assert_eq!(request.body, SELECTOR);
    let expected = base64::engine::general_purpose::STANDARD.encode("admin:s3cret");
    assert_eq!(request.authorization, Some(format!("Basic {expected}")));
}

#[tokio::test]
async fn credentials_are_decoded_and_requests_work_without_them() {
    let couch = FakeCouch::start().await;
    let source = CouchSource::new(&couch.url("me:p%40ss%3Aword@"), "{}").unwrap();
    source.changes("0").await.unwrap();
    let expected = base64::engine::general_purpose::STANDARD.encode("me:p@ss:word");
    assert_eq!(
        couch.requests()[0].authorization,
        Some(format!("Basic {expected}"))
    );

    let source = CouchSource::new(&couch.url(""), "{}").unwrap();
    source.changes("0").await.unwrap();
    assert_eq!(couch.requests()[1].authorization, None);
}

#[tokio::test]
async fn returns_documents_revisions_and_the_new_position() {
    let couch = FakeCouch::start().await;
    couch.reply(
        200,
        json!({"last_seq": "9-z", "results": [
            row("a", "2-aa"),
            {"id": "b", "seq": "x", "changes": [{"rev": "3-bb"}], "deleted": true,
             "doc": {"_id": "b", "_rev": "3-bb", "_deleted": true}},
        ]}),
    );
    let source = CouchSource::new(&couch.url(""), SELECTOR).unwrap();
    let batch = source.changes("0").await.unwrap();

    assert_eq!(batch.seq, "9-z");
    assert_eq!(batch.changes.len(), 2);
    assert_eq!(batch.changes[0].id, "a");
    assert_eq!(batch.changes[0].rev, "2-aa");
    assert!(!batch.changes[0].deleted);
    assert_eq!(batch.changes[0].doc["type"], "item");
    assert!(batch.changes[1].deleted);
}

#[tokio::test]
async fn takes_the_revision_from_the_document_when_it_is_newer() {
    let couch = FakeCouch::start().await;
    couch.reply(
        200,
        json!({"last_seq": "1", "results": [{"id": "a", "changes": [{"rev": "1-old"}],
               "doc": {"_id": "a", "_rev": "2-new"}}]}),
    );
    let source = CouchSource::new(&couch.url(""), SELECTOR).unwrap();
    assert_eq!(source.changes("0").await.unwrap().changes[0].rev, "2-new");
}

#[tokio::test]
async fn numeric_sequences_are_accepted() {
    let couch = FakeCouch::start().await;
    couch.reply(200, json!({"last_seq": 42, "results": []}));
    let source = CouchSource::new(&couch.url(""), SELECTOR).unwrap();
    assert_eq!(source.changes("0").await.unwrap().seq, "42");
}

#[tokio::test]
async fn no_changes_gives_an_empty_batch_with_a_position() {
    let couch = FakeCouch::start().await;
    couch.reply(200, json!({"last_seq": "5-q", "results": []}));
    let source = CouchSource::new(&couch.url(""), SELECTOR).unwrap();
    let batch = source.changes("5-q").await.unwrap();
    assert!(batch.changes.is_empty());
    assert_eq!(batch.seq, "5-q");
}

#[tokio::test]
async fn http_errors_say_what_couchdb_said_and_hide_the_password() {
    let couch = FakeCouch::start().await;
    couch.reply(
        401,
        json!({"error": "unauthorized", "reason": "Name or password is incorrect."}),
    );
    let source = CouchSource::new(&couch.url("admin:s3cret@"), SELECTOR).unwrap();
    let error = source.changes("0").await.unwrap_err();
    assert!(matches!(error, SourceError::Status { code: 401, .. }));
    let message = error.to_string();
    assert!(
        message.contains("unauthorized: Name or password is incorrect."),
        "{message}"
    );
    assert!(!message.contains("s3cret"));

    // An error that is not CouchDB's own, such as a proxy page.
    couch.reply(502, json!("bad gateway"));
    let error = source.changes("0").await.unwrap_err();
    assert!(matches!(error, SourceError::Status { code: 502, .. }));
}

#[tokio::test]
async fn unreachable_server_is_an_error_without_the_password() {
    let source = CouchSource::new("http://admin:s3cret@127.0.0.1:1/db", SELECTOR).unwrap();
    let message = source.changes("0").await.unwrap_err().to_string();
    assert!(message.starts_with("request failed"), "{message}");
    assert!(!message.contains("s3cret"), "{message}");
}

#[tokio::test]
async fn malformed_answers_are_refused() {
    let couch = FakeCouch::start().await;
    let source = CouchSource::new(&couch.url(""), SELECTOR).unwrap();
    for body in [
        json!({"results": [{"id": "a", "changes": [{"rev": "1-a"}]}], "last_seq": "1"}),
        json!({"results": [{"id": "a", "doc": "text"}], "last_seq": "1"}),
        json!({"results": []}),
        json!([]),
    ] {
        couch.reply(200, body.clone());
        let error = source.changes("0").await.unwrap_err();
        assert!(matches!(error, SourceError::Decode(_)), "{body}: {error}");
    }
}

#[tokio::test]
async fn bad_connection_strings_are_refused() {
    assert!(CouchSource::new("not a url", SELECTOR).is_err());
    assert!(CouchSource::new("mailto:someone@example.com", SELECTOR).is_err());
}

#[tokio::test]
async fn delivers_batches_in_order_and_continues_from_each_position() {
    let couch = FakeCouch::start().await;
    couch.reply(
        200,
        json!({"last_seq": "2-b", "results": [row("a", "1-a")]}),
    );
    couch.reply(
        200,
        json!({"last_seq": "5-e", "results": [row("b", "1-b"), row("c", "1-c")]}),
    );
    let source = CouchSource::new(&couch.url(""), SELECTOR)
        .unwrap()
        .timing(fast());
    let (mut batches, _task) = source.spawn("0".into(), 2);

    let first = batches.recv().await.unwrap();
    let second = batches.recv().await.unwrap();
    assert_eq!((first.seq.as_str(), first.changes.len()), ("2-b", 1));
    assert_eq!((second.seq.as_str(), second.changes.len()), ("5-e", 2));

    let since: Vec<String> = couch
        .requests_at_least(3)
        .await
        .iter()
        .take(3)
        .map(|r| r.query["since"].clone())
        .collect();
    assert_eq!(since, ["0", "2-b", "5-e"]);
}

#[tokio::test]
async fn empty_answers_are_not_delivered_but_move_the_position() {
    let couch = FakeCouch::start().await;
    couch.reply(200, json!({"last_seq": "4-d", "results": []}));
    couch.reply(
        200,
        json!({"last_seq": "6-f", "results": [row("a", "1-a")]}),
    );
    let source = CouchSource::new(&couch.url(""), SELECTOR)
        .unwrap()
        .timing(fast());
    let (mut batches, _task) = source.spawn("0".into(), 2);

    let batch = batches.recv().await.unwrap();
    assert_eq!(batch.seq, "6-f");
    assert_eq!(couch.requests()[1].query["since"], "4-d");
}

#[tokio::test]
async fn failed_requests_are_retried() {
    let couch = FakeCouch::start().await;
    couch.reply(500, json!({"error": "internal"}));
    couch.reply(401, json!({"error": "unauthorized"}));
    couch.reply(
        200,
        json!({"last_seq": "1-a", "results": [row("a", "1-a")]}),
    );
    let source = CouchSource::new(&couch.url(""), SELECTOR)
        .unwrap()
        .timing(fast());
    let (mut batches, _task) = source.spawn("0".into(), 1);

    let batch = tokio::time::timeout(Duration::from_secs(5), batches.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch.seq, "1-a");
    // Every retry asks from the same position.
    let since: Vec<String> = couch
        .requests()
        .iter()
        .take(3)
        .map(|r| r.query["since"].clone())
        .collect();
    assert_eq!(since, ["0", "0", "0"]);
}

#[tokio::test]
async fn reads_only_a_little_ahead_of_the_consumer() {
    let couch = FakeCouch::start().await;
    for i in 1..=10 {
        couch.reply(
            200,
            json!({"last_seq": format!("{i}-x"), "results": [row(&format!("d{i}"), "1-a")]}),
        );
    }
    let source = CouchSource::new(&couch.url(""), SELECTOR)
        .unwrap()
        .timing(fast());
    let (mut batches, _task) = source.spawn("0".into(), 1);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // One batch waiting, one held by the reader, and at most one request in flight.
    assert!(
        couch.requests().len() <= 3,
        "{} requests",
        couch.requests().len()
    );

    // Nothing was lost along the way.
    for i in 1..=10 {
        assert_eq!(batches.recv().await.unwrap().seq, format!("{i}-x"));
    }
}

#[tokio::test]
async fn stops_when_the_consumer_goes_away() {
    let couch = FakeCouch::start().await;
    let source = CouchSource::new(&couch.url(""), SELECTOR)
        .unwrap()
        .timing(fast());
    let (batches, task) = source.spawn("0".into(), 1);
    drop(batches);
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
}

// ---- where the address and credentials come from ----

use c2s_core::{Connection, Endpoint, SecretRef, TlsFiles};

/// A file that only its owner can read, removed with the value.
struct Private(std::path::PathBuf);

impl Private {
    fn new(name: &str, text: &str) -> Self {
        use std::os::unix::fs::PermissionsExt;
        let path = std::env::temp_dir().join(format!("c2s-source-{}-{name}", std::process::id()));
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        Private(path)
    }

    fn set(&self, text: &str) {
        std::fs::write(&self.0, text).unwrap();
    }

    fn secret(&self) -> SecretRef {
        SecretRef::File(self.0.to_string_lossy().into_owned())
    }
}

impl Drop for Private {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn connection(url: &Private, user: Option<&Private>, password: Option<&Private>) -> Connection {
    Connection {
        endpoint: Endpoint {
            url: url.secret(),
            user: user.map(Private::secret),
            password: password.map(Private::secret),
        },
        tls: TlsFiles::default(),
    }
}

fn basic(user: &str, password: &str) -> Option<String> {
    let encoded = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
    Some(format!("Basic {encoded}"))
}

#[tokio::test]
async fn credentials_can_be_kept_apart_from_the_address() {
    let couch = FakeCouch::start().await;
    let url = Private::new("apart-url", &couch.url(""));
    let user = Private::new("apart-user", "admin\n");
    let password = Private::new("apart-password", "s3cret\n");
    let source = CouchSource::connect(&connection(&url, Some(&user), Some(&password)), "{}");
    source.unwrap().changes("0").await.unwrap();
    assert_eq!(couch.requests()[0].authorization, basic("admin", "s3cret"));

    // The user may stay in the address, with only the password kept apart.
    url.set(&couch.url("admin@"));
    let source = CouchSource::connect(&connection(&url, None, Some(&password)), "{}");
    source.unwrap().changes("0").await.unwrap();
    assert_eq!(couch.requests()[1].authorization, basic("admin", "s3cret"));
}

#[tokio::test]
async fn credentials_given_two_ways_are_refused() {
    let couch = FakeCouch::start().await;
    let password = Private::new("twice-password", "s3cret");
    let user = Private::new("twice-user", "admin");
    let url = Private::new("twice-url", &couch.url("admin:other@"));
    let both = connection(&url, None, Some(&password));
    let error = CouchSource::connect(&both, "{}").unwrap_err().to_string();
    assert!(error.contains("has a password, and so does"), "{error}");

    url.set(&couch.url("admin@"));
    let error = CouchSource::connect(&connection(&url, Some(&user), None), "{}");
    assert!(error.unwrap_err().to_string().contains("has a user"));

    url.set(&couch.url(""));
    let alone = connection(&url, None, Some(&password));
    let error = CouchSource::connect(&alone, "{}").unwrap_err().to_string();
    assert!(error.contains("a password needs a user"), "{error}");
}

#[tokio::test]
async fn a_rotated_password_is_used_after_a_failed_request() {
    let couch = FakeCouch::start().await;
    couch.reply(401, json!({"error": "unauthorized", "reason": "no"}));
    let url = Private::new("rotate-url", &couch.url(""));
    let user = Private::new("rotate-user", "admin");
    let password = Private::new("rotate-password", "old");
    let source = CouchSource::connect(&connection(&url, Some(&user), Some(&password)), "{}")
        .unwrap()
        .timing(Timing {
            retry_initial: Duration::from_millis(300),
            ..fast()
        });
    let (_batches, task) = source.spawn("0".into(), 1);
    couch.requests_at_least(1).await;
    password.set("new\n");

    let requests = couch.requests_at_least(2).await;
    task.abort();
    assert_eq!(requests[0].authorization, basic("admin", "old"));
    assert_eq!(requests[1].authorization, basic("admin", "new"));
}

#[tokio::test]
async fn a_new_address_is_used_after_a_failed_request() {
    let (first, second) = (FakeCouch::start().await, FakeCouch::start().await);
    first.reply(503, json!({"error": "unavailable"}));
    let url = Private::new("move-url", &first.url(""));
    let source = CouchSource::connect(&connection(&url, None, None), "{}")
        .unwrap()
        .timing(Timing {
            retry_initial: Duration::from_millis(300),
            ..fast()
        });
    let (_batches, task) = source.spawn("0".into(), 1);
    first.requests_at_least(1).await;
    url.set(&second.url(""));

    let requests = second.requests_at_least(1).await;
    task.abort();
    assert_eq!(requests.len(), 1);
}

#[tokio::test]
async fn a_connection_that_cannot_be_read_again_keeps_the_old_one() {
    let couch = FakeCouch::start().await;
    couch.reply(503, json!({"error": "unavailable"}));
    let url = Private::new("keep-url", &couch.url(""));
    let source = CouchSource::connect(&connection(&url, None, None), "{}")
        .unwrap()
        .timing(fast());
    drop(url);
    let (_batches, task) = source.spawn("0".into(), 1);
    let requests = couch.requests_at_least(2).await;
    task.abort();
    assert!(requests.len() >= 2);
}

#[tokio::test]
async fn certificates_that_cannot_be_used_are_named_without_their_content() {
    let couch = FakeCouch::start().await;
    let url = Private::new("tls-url", &couch.url(""));
    let junk = Private::new("tls-junk", "not a certificate, canary-content");
    let mut with = connection(&url, None, None);
    with.tls.ca_file = Some(junk.0.to_string_lossy().into_owned());
    let error = CouchSource::connect(&with, "{}").unwrap_err().to_string();
    assert!(error.contains("not a PEM certificate"), "{error}");
    assert!(!error.contains("canary-content"));

    with.tls.ca_file = Some("/no/such/ca.pem".into());
    let error = CouchSource::connect(&with, "{}").unwrap_err().to_string();
    assert!(error.contains("cannot read /no/such/ca.pem"), "{error}");
}

// ---- a password never shows ----

const CANARY: &str = "canary-9f3a7c1e";

/// Everything a failure can print, and the source itself.
fn shown(error: &SourceError, source: &CouchSource) -> String {
    format!("{error} {error:?} {source:?}")
}

#[tokio::test]
async fn a_password_is_not_shown_by_any_failure() {
    // Refused connection.
    let refused = CouchSource::new(&format!("http://me:{CANARY}@127.0.0.1:1/db"), "{}")
        .unwrap()
        .timing(fast());
    let error = refused.changes("0").await.unwrap_err();
    assert!(!shown(&error, &refused).contains(CANARY), "refused");

    // An answer that refuses the password, and one that is nonsense.
    let couch = FakeCouch::start().await;
    couch.reply(
        401,
        json!({"error": "unauthorized", "reason": "bad password"}),
    );
    let source = CouchSource::new(&couch.url(&format!("me:{CANARY}@")), "{}").unwrap();
    let error = source.changes("0").await.unwrap_err();
    assert!(!shown(&error, &source).contains(CANARY), "401");
    assert!(matches!(error, SourceError::Status { code: 401, .. }));

    // Addresses that cannot be used.
    for bad in [
        format!("http://me:{CANARY}@:80/db"),
        format!("http://me:{CANARY}@host:notaport/db"),
        format!("mailto:me:{CANARY}@host"),
        format!("http://me:{CANARY}@host"),
        format!("not a url {CANARY}"),
    ] {
        if let Err(error) = CouchSource::new(&bad, "{}") {
            assert!(!error.to_string().contains(CANARY), "{bad}: {error}");
        }
    }

    // Credentials kept apart.
    let url = Private::new("canary-url", &format!("http://me:{CANARY}@127.0.0.1:1/db"));
    let password = Private::new("canary-password", CANARY);
    let error = CouchSource::connect(&connection(&url, None, Some(&password)), "{}");
    assert!(!error.unwrap_err().to_string().contains(CANARY));
}

// ---- reading to the end of the feed ----

#[tokio::test]
async fn reading_to_the_end_stops_there_without_waiting() {
    let couch = FakeCouch::start().await;
    couch.reply(
        200,
        json!({"last_seq": "2-a", "results": [row("a", "1-a"), row("b", "1-b")]}),
    );
    couch.reply(
        200,
        json!({"last_seq": "3-a", "results": [row("c", "1-c")]}),
    );
    let source = CouchSource::new(&couch.url(""), SELECTOR).unwrap().limit(2);
    let (mut batches, _task) = source.spawn_to_end("0".into(), 2);

    let first = batches.recv().await.unwrap();
    assert_eq!(first.changes.len(), 2);
    let second = batches.recv().await.unwrap();
    assert_eq!(second.seq, "3-a");
    // The next answer is empty, which is the end.
    let end = tokio::time::timeout(Duration::from_secs(5), batches.recv()).await;
    assert!(end.unwrap().is_none());

    let requests = couch.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].query["since"], "0");
    assert_eq!(requests[1].query["since"], "2-a");
    assert_eq!(requests[2].query["since"], "3-a");
    // It asks for what is there, and does not wait for more.
    assert!(requests.iter().all(|r| r.query["feed"] == "normal"));
    assert!(requests.iter().all(|r| !r.query.contains_key("timeout")));
}

#[tokio::test]
async fn reading_to_the_end_retries_failures() {
    let couch = FakeCouch::start().await;
    couch.reply(503, json!({"error": "unavailable"}));
    couch.reply(
        200,
        json!({"last_seq": "1-a", "results": [row("a", "1-a")]}),
    );
    let source = CouchSource::new(&couch.url(""), SELECTOR)
        .unwrap()
        .timing(fast());
    let (mut batches, _task) = source.spawn_to_end("0".into(), 1);
    assert_eq!(batches.recv().await.unwrap().changes.len(), 1);
    assert!(batches.recv().await.is_none());
    // The failed request asked for the same position as the one that worked.
    let requests = couch.requests();
    assert_eq!(requests[0].query["since"], requests[1].query["since"]);
}

#[tokio::test]
async fn following_the_feed_still_waits_for_changes() {
    let couch = FakeCouch::start().await;
    let source = CouchSource::new(&couch.url(""), SELECTOR).unwrap();
    source.changes("0").await.unwrap();
    let request = &couch.requests()[0];
    assert_eq!(request.query["feed"], "longpoll");
    assert!(request.query.contains_key("timeout"));
}

#[tokio::test]
async fn it_tells_how_far_behind_the_feed_is_and_when_requests_fail() {
    let couch = FakeCouch::start().await;
    couch.reply(503, json!({"error": "unavailable"}));
    couch.reply(
        200,
        json!({"last_seq": "1-a", "results": [row("a", "1-a")], "pending": 41}),
    );
    couch.reply(200, json!({"last_seq": "1-a", "results": [], "pending": 0}));
    let status = Arc::new(Status::new(["f"], []));
    let source = CouchSource::new(&couch.url(""), SELECTOR)
        .unwrap()
        .timing(fast())
        .report(status.clone(), "f");
    let (mut batches, _task) = source.spawn("0".into(), 1);
    batches.recv().await.unwrap();

    let feed = status.feeds().remove(0).1;
    assert_eq!(feed.errors, 1);
    assert_eq!(feed.pending, Some(41));
    assert!(!feed.failing && feed.last_poll.is_some());

    // The next answer, with nothing left, is told as well.
    let wait = async {
        while status.feeds()[0].1.pending != Some(0) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .unwrap();
}

#[test]
fn a_changes_answer_without_pending_is_still_read() {
    let body = json!({"last_seq": "1-a", "results": []}).to_string();
    let (batch, pending) = parse_with_pending(body.as_bytes()).unwrap();
    assert_eq!((batch.seq.as_str(), pending), ("1-a", None));
}
