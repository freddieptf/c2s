//! A small HTTP server for health checks and metrics. It answers three pages
//! to GET and nothing else, and keeps no connection open.
//!
//! - `/healthz`: 200 while the engine answers and no sink's worker has died.
//! - `/readyz`: 200 once every feed has been read and is not far behind, and
//!   no sink is stuck; 503 with the reasons otherwise.
//! - `/metrics`: the Prometheus text format.

use std::sync::Arc;
use std::time::Duration;

use c2s_core::{Limits, Status};
use c2s_engine::Engine;
use log::{info, warn};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::report;

pub struct Monitor {
    pub engine: Arc<Engine>,
    pub status: Arc<Status>,
    pub limits: Limits,
    pub wait: Duration,
}

pub struct Page {
    pub code: u16,
    pub kind: &'static str,
    pub body: String,
}

fn text(code: u16, body: impl Into<String>) -> Page {
    Page {
        code,
        kind: "text/plain; charset=utf-8",
        body: body.into(),
    }
}

impl Monitor {
    /// The page for a request.
    pub async fn page(&self, method: &str, path: &str) -> Page {
        if method != "GET" && method != "HEAD" {
            return text(405, "only GET\n");
        }
        match path.split('?').next().unwrap_or(path) {
            "/healthz" => self.healthy().await,
            "/readyz" => self.ready().await,
            "/metrics" => self.metrics().await,
            _ => text(404, "try /healthz, /readyz or /metrics\n"),
        }
    }

    async fn healthy(&self) -> Page {
        let answered = tokio::time::timeout(self.wait, self.engine.batch()).await;
        if !matches!(answered, Ok(Ok(_))) {
            return text(503, "the engine does not answer\n");
        }
        let stopped: Vec<String> = self
            .status
            .sinks()
            .into_iter()
            .filter(|(_, sink)| sink.stopped)
            .map(|(id, _)| id)
            .collect();
        match stopped.is_empty() {
            true => text(200, "ok\n"),
            false => text(
                503,
                format!("the worker of sink {} has stopped\n", stopped.join(", ")),
            ),
        }
    }

    async fn ready(&self) -> Page {
        match tokio::time::timeout(self.wait, self.engine.metrics()).await {
            Ok(Ok(held)) => {
                let problems = report::problems(&self.status, &held, &self.limits);
                text(
                    if problems.is_empty() { 200 } else { 503 },
                    report::readiness(&problems),
                )
            }
            Ok(Err(error)) => text(503, format!("not ready:\n- the engine failed: {error}\n")),
            Err(_) => text(503, "not ready:\n- the engine is busy\n"),
        }
    }

    async fn metrics(&self) -> Page {
        match tokio::time::timeout(self.wait, self.engine.metrics()).await {
            Ok(Ok(held)) => Page {
                code: 200,
                kind: "text/plain; version=0.0.4; charset=utf-8",
                body: report::metrics(&self.status, &held, &self.limits, env!("CARGO_PKG_VERSION")),
            },
            Ok(Err(error)) => text(503, format!("the engine failed: {error}\n")),
            Err(_) => text(503, "the engine is busy\n"),
        }
    }
}

fn reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Service Unavailable",
    }
}

/// Reads the request line and answers. Anything else the client sends is ignored.
async fn handle(mut socket: TcpStream, monitor: Arc<Monitor>) {
    let mut head = vec![0u8; 4096];
    let mut length = 0;
    let read = async {
        // The request line is all that is needed, and it ends at the first newline.
        while length < head.len() {
            match socket.read(&mut head[length..]).await {
                Ok(0) | Err(_) => break,
                Ok(n) => length += n,
            }
            if head[..length].contains(&b'\n') {
                break;
            }
        }
    };
    if tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .is_err()
        || length == 0
    {
        return;
    }
    let request = String::from_utf8_lossy(&head[..length]).into_owned();
    let mut words = request.lines().next().unwrap_or("").split_whitespace();
    let (method, path) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
    let page = match path.starts_with('/') {
        true => monitor.page(method, path).await,
        false => text(404, "try /healthz, /readyz or /metrics\n"),
    };
    let body = if method == "HEAD" { "" } else { &page.body };
    let response = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{}",
        page.code,
        reason(page.code),
        page.kind,
        page.body.len(),
        body
    );
    let _ = socket.write_all(response.as_bytes()).await;
    let _ = socket.shutdown().await;
}

/// Answers requests on `listener` for good.
pub async fn serve(listener: TcpListener, monitor: Arc<Monitor>) -> Result<(), String> {
    if let Ok(address) = listener.local_addr() {
        info!("health and metrics on http://{address}");
    }
    loop {
        match listener.accept().await {
            Ok((socket, _)) => {
                tokio::spawn(handle(socket, monitor.clone()));
            }
            // Running out of file handles passes; do not spin on it.
            Err(error) => {
                warn!("cannot accept a connection: {error}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use c2s_engine::config::Config;

    const CONFIG: &str = r#"
state: ":memory:"
sinks:
  - {id: local, type: sqlite, path: out.sqlite}
feeds:
  - id: main
    selector: '{"selector": {"_id": {"$gt": null}}}'
    sources:
      - id: item
        where: doc->>'type' = 'item'
        fields:
          - {name: id, expr: "doc->>'_id'", type: text}
views:
  - {name: item, from: item, key: [id]}
"#;

    async fn start() -> (std::net::SocketAddr, Arc<Status>) {
        let engine = Arc::new(Engine::open(Config::parse(CONFIG).unwrap()).await.unwrap());
        let status = engine.status();
        let monitor = Arc::new(Monitor {
            engine,
            status: status.clone(),
            limits: Limits::default(),
            wait: Duration::from_secs(5),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, monitor));
        (address, status)
    }

    /// The answer to a request, as the status line and body.
    async fn ask(address: std::net::SocketAddr, request: &str) -> (String, String) {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).await.unwrap();
        let (head, body) = answer.split_once("\r\n\r\n").unwrap_or((&answer, ""));
        (
            head.lines().next().unwrap_or("").to_string(),
            body.to_string(),
        )
    }

    fn get(path: &str) -> String {
        format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n")
    }

    #[tokio::test]
    async fn the_engine_answering_is_healthy_and_a_dead_sink_worker_is_not() {
        let (address, status) = start().await;
        assert_eq!(
            ask(address, &get("/healthz")).await,
            ("HTTP/1.1 200 OK".into(), "ok\n".into())
        );
        status.sink_stopped("local");
        let (line, body) = ask(address, &get("/healthz")).await;
        assert!(line.contains("503"), "{line}");
        assert!(body.contains("sink local"), "{body}");
    }

    #[tokio::test]
    async fn it_is_ready_once_the_feed_has_been_read() {
        let (address, status) = start().await;
        let (line, body) = ask(address, &get("/readyz")).await;
        assert!(line.contains("503"), "{line}");
        assert!(body.contains("feed main has not been read yet"), "{body}");

        status.feed_polled("main", Some(0));
        status.sink_current("local");
        assert_eq!(
            ask(address, &get("/readyz")).await,
            ("HTTP/1.1 200 OK".into(), "ready\n".into())
        );

        // Far behind is not ready, and catching up is.
        status.feed_polled("main", Some(1_000_000));
        let (line, body) = ask(address, &get("/readyz")).await;
        assert!(
            line.contains("503") && body.contains("1000000 changes behind"),
            "{line} {body}"
        );
        status.feed_polled("main", Some(3));
        assert!(ask(address, &get("/readyz")).await.0.contains("200"));
    }

    #[tokio::test]
    async fn metrics_are_served_in_the_prometheus_text_format() {
        let (address, status) = start().await;
        status.feed_polled("main", Some(12));
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(get("/metrics?x=1").as_bytes())
            .await
            .unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 200 OK"), "{answer}");
        assert!(
            answer.contains("Content-Type: text/plain; version=0.0.4"),
            "{answer}"
        );
        assert!(
            answer.contains("c2s_feed_pending_changes{feed=\"main\"} 12"),
            "{answer}"
        );
        assert!(
            answer.contains("c2s_source_rows{source=\"item\"} 0"),
            "{answer}"
        );
        assert!(answer.contains("# TYPE c2s_batch counter"), "{answer}");
    }

    #[tokio::test]
    async fn other_requests_get_plain_refusals() {
        let (address, _) = start().await;
        assert!(ask(address, &get("/nope")).await.0.contains("404"));
        assert!(ask(address, "POST /metrics HTTP/1.1\r\n\r\n")
            .await
            .0
            .contains("405"));
        // A request with no body to speak of, and nonsense, do not hurt it.
        assert!(ask(address, "garbage\r\n\r\n").await.0.contains("404"));
        assert!(ask(address, "HEAD /healthz HTTP/1.1\r\n\r\n")
            .await
            .1
            .is_empty());
        assert!(ask(address, &get("/healthz")).await.0.contains("200"));
    }

    #[tokio::test]
    async fn a_client_that_says_nothing_does_not_hold_the_server() {
        let (address, _) = start().await;
        let _quiet = TcpStream::connect(address).await.unwrap();
        assert!(ask(address, &get("/healthz")).await.0.contains("200"));
    }
}
