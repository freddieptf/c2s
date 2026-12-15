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
        format!("http://{userinfo}{}/medic", self.addr)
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
           "doc": {"_id": id, "_rev": rev, "form": "death_report"}})
}

fn fast() -> Timing {
    Timing {
        longpoll: Duration::from_secs(5),
        idle_gap: Duration::from_millis(10),
        retry_initial: Duration::from_millis(10),
        retry_max: Duration::from_millis(40),
    }
}

const SELECTOR: &str = r#"{"selector": {"form": "death_report"}}"#;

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
    assert_eq!(request.path, "/medic/_changes");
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
    assert_eq!(batch.changes[0].doc["form"], "death_report");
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
    let source = CouchSource::new("http://admin:s3cret@127.0.0.1:1/medic", SELECTOR).unwrap();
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
