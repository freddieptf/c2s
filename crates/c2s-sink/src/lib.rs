use std::sync::{atomic::AtomicU64, Arc};

pub mod config;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub type Sequence = Arc<AtomicU64>;

#[derive(Serialize, Deserialize)]
pub struct DocRef {
    pub id: String,
    pub rev: String,
}

pub struct Change {
    pub id: String,
    pub rev: String,
    pub deleted: Option<bool>,
}

pub struct Changeset {
    pub seq: String,
    pub changes: Vec<Change>,
}

#[async_trait]
pub trait Remote: Send + Sync + 'static {
    type Error: std::error::Error + 'static;

    async fn get_changes(
        &self,
        since: Option<String>,
        selector: Option<String>,
    ) -> Result<Changeset, Self::Error>;

    async fn get_docs(&self, doc_ids: Vec<DocRef>) -> Result<Vec<serde_json::Value>, Self::Error>;
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub name: String,
    pub expr: String,
    pub r#type: String,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct GroupKey {
    pub name: String,
    pub expr: String,
}

#[derive(Clone)]
pub enum Function {
    Count(String),
    Sum(String),
}

#[derive(Clone)]
pub struct Aggregate {
    pub name: String,
    pub function: Function,
    pub filter: Option<String>,
}

#[derive(Clone)]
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

#[derive(Clone)]
pub struct View {
    pub name: String,
    /// The fields of the feed the view reads from.
    pub fields: Vec<Column>,
    pub kind: ViewKind,
}

#[async_trait]
pub trait Sink: Send + Sync + 'static {
    type Error: std::error::Error + 'static;

    async fn get_sequence(&self, id: &str) -> Result<String, Self::Error>;

    async fn log_change(
        &self,
        log_id: &str,
        log_seq: u64,
        feed_id: &str,
        changes: Changeset,
    ) -> Result<(), Self::Error>;

    /// The last batch applied to a view, or 0.
    async fn applied_batch(&self, view: &str) -> Result<u64, Self::Error>;

    /// Applies one batch to a view and records it, atomically. Batches must be
    /// applied in order. One that was already applied is ignored.
    async fn apply_changes(
        &self,
        batch_seq: u64,
        feed_id: &str,
        view: &View,
    ) -> Result<(), Self::Error>;

    async fn create_view(&self, view: &View) -> Result<(), Self::Error>;

    async fn delete_docs(&self, log_seq: u64) -> Result<(), Self::Error>;
}
