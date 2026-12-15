use async_trait::async_trait;
use c2s_sink::{Change, Changeset, DocRef, Remote};
use log::warn;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::{
    io::{Error, ErrorKind},
    sync::Arc,
    time::Duration,
};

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
    type Error = reqwest::Error;

    async fn get_changes(
        &self,
        since: Option<String>,
        selector: Option<String>,
    ) -> Result<Changeset, Self::Error> {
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

        let results: Changes = response.json().await?;
        let changes = results
            .results
            .iter()
            .map(|e| Change {
                id: e.id.clone(),
                rev: e.changes[0].rev.clone(),
                deleted: e.deleted.clone(),
            })
            .collect();

        Ok(Changeset {
            seq: results.last_seq,
            changes,
        })
    }

    async fn get_docs(&self, doc_ids: Vec<DocRef>) -> Result<Vec<serde_json::Value>, Self::Error> {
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
    pub id: String,
    last_seq: Option<String>,
    selector: Option<String>,
    client: Arc<Box<dyn Remote<Error = reqwest::Error>>>,
}

impl ChangesFeed {
    pub fn new(
        id: String,
        client: Arc<Box<dyn Remote<Error = reqwest::Error>>>,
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

    pub async fn poll_changes(&mut self) -> Result<Changeset, Error> {
        let max = 2_u32.pow(8);
        let mut backoff = 1;
        loop {
            match self
                .client
                .get_changes(self.last_seq.clone(), self.selector.clone())
                .await
            {
                Ok(changeset) => {
                    if changeset.changes.len() > 0 {
                        self.last_seq = Some(changeset.seq.clone());
                        return Ok(changeset);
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
