use std::{
    io::{self, Error, ErrorKind},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use log::{error, info, warn};
use reqwest::Url;
use serde::{Deserialize, Serialize};

use crate::state::{Database, Remote};

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Rev {
    pub rev: String,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Event {
    pub id: String,
    pub seq: String,
    pub changes: Vec<Rev>,
    pub deleted: Option<bool>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Changes {
    pub last_seq: String,
    pub results: Vec<Event>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct DocRef {
    pub id: String,
    pub rev: String,
}

#[derive(Serialize)]
pub struct BulkDocRequest {
    pub docs: Vec<DocRef>,
}

#[derive(Deserialize)]
struct BulkDocItem {
    ok: Option<serde_json::Value>,
    error: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct BulkDocResultItem {
    docs: Vec<BulkDocItem>,
}

#[derive(Deserialize)]
struct BulkDocResult {
    results: Vec<BulkDocResultItem>,
}

pub struct Client {
    conn_str: String,
    client: reqwest::Client,
}

impl Client {
    pub fn new(conn_str: String) -> Self {
        Self {
            conn_str,
            client: reqwest::Client::new(),
        }
    }
}

#[async_trait]
impl Remote for Client {
    async fn get_changes(
        &self,
        since: Option<String>,
        selector: Option<String>,
    ) -> Result<Changes, reqwest::Error> {
        let url = Url::parse_with_params(
            &format!("{}/_changes?filter=_selector&limit=1024", &self.conn_str),
            [("since", since.unwrap_or("0".to_string()))],
        )
        .unwrap();
        let response = self
            .client
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(selector.unwrap_or_default())
            .send()
            .await?;
        response.json().await
    }

    async fn get_docs(
        &self,
        doc_ids: Vec<DocRef>,
    ) -> Result<Vec<serde_json::Value>, reqwest::Error> {
        let url = Url::parse(&format!("{}/_bulk_get", &self.conn_str)).unwrap();
        let req_body = BulkDocRequest { docs: doc_ids };
        let response = self
            .client
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(serde_json::to_string(&req_body).unwrap())
            .send()
            .await?;
        let result: BulkDocResult = response.json().await?;
        let docs = result
            .results
            .iter()
            .map(|result| {
                if result.docs[0].ok.is_some() {
                    return result.docs[0].ok.clone().unwrap();
                }
                result.docs[0].error.clone().unwrap().clone()
            })
            .collect();
        Ok(docs)
    }
}

pub struct ChangesFeed {
    id: String,
    last_seq: Option<String>,
    selector: Option<String>,
    client: Arc<Box<dyn Remote>>,
}

impl ChangesFeed {
    pub fn new(
        id: String,
        client: Arc<Box<dyn Remote>>,
        selector: Option<String>,
        last_seq: Option<String>,
    ) -> Self {
        Self {
            id,
            client,
            selector,
            last_seq,
        }
    }

    async fn poll_changes(&mut self) -> Result<Changes, Error> {
        let max = 2_u32.pow(8);
        let mut backoff = 1;
        loop {
            match self
                .client
                .get_changes(self.last_seq.clone(), self.selector.clone())
                .await
            {
                Ok(changes) => {
                    if changes.results.len() > 0 {
                        self.last_seq = Some(changes.last_seq.clone());
                        return Ok(changes);
                    }
                    backoff = std::cmp::min(backoff * 2, max);
                }
                Err(err) => {
                    warn!("error while trying to get changes {:?}", err);
                    if backoff >= max {
                        return Err(Error::new(ErrorKind::Other, err));
                    }
                    backoff = std::cmp::min(backoff * 2, max);
                }
            }
            tokio::time::sleep(Duration::from_secs(backoff.into())).await;
        }
    }
}

pub type Sequence = Arc<AtomicU64>;

pub struct Log {
    id: String,
    sequence: Sequence,
    feed: ChangesFeed,
    state: Arc<Box<dyn Database>>,
}

impl Log {
    pub fn new(
        id: String,
        sequence: Sequence,
        feed: ChangesFeed,
        state: Arc<Box<dyn Database>>,
    ) -> Self {
        Self {
            id,
            sequence,
            feed,
            state,
        }
    }

    pub async fn run(&mut self) -> std::io::Result<()> {
        info!("logging");
        loop {
            match self.feed.poll_changes().await {
                Ok(changes) => self.commit(&self.feed.id, changes).await?,
                Err(err) => {
                    error!("failed to get changes {:?}", err);
                }
            }
        }
    }

    async fn commit(&self, feed_id: &str, changes: Changes) -> std::io::Result<()> {
        info!("commit {} changes", changes.results.len());
        let seq = self.sequence.load(Ordering::Relaxed) + 1;
        self.state
            .save_batch(&self.id, seq, feed_id, &changes.last_seq, changes.results)
            .await
            .map_err(|e| Error::new(ErrorKind::Other, e.to_string()))?;
        self.sequence.store(seq, Ordering::Relaxed);
        info!("commited!");
        Ok(())
    }
}
