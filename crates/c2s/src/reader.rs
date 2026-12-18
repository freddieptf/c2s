//! The readers a feed can use, behind one name.

use std::sync::Arc;

use c2s_core::{Batch, Status};
use c2s_engine::config::{Feed, FeedKind};
use c2s_source::CouchSource;
use c2s_source_mongo::MongoSource;
use c2s_source_postgres::{PostgresSource, Table};
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinHandle;

pub enum Reader {
    Couch(CouchSource),
    Mongo(MongoSource),
    Postgres(PostgresSource),
}

type Batches = (Receiver<Batch>, JoinHandle<()>);

impl Reader {
    /// Opens a reader on a feed. The address and password are read from the
    /// environment or from files.
    pub async fn open(feed: &Feed) -> Result<Self, String> {
        let fail = |e: &dyn std::fmt::Display| format!("feed {}: {e}", feed.id);
        match &feed.kind {
            FeedKind::Couch => CouchSource::connect(&feed.connection, &feed.selector)
                .map(|source| Reader::Couch(source.limit(feed.batch_size)))
                .map_err(|e| fail(&e)),
            FeedKind::Mongo {
                database,
                collection,
            } => MongoSource::connect(&feed.connection, database, collection, &feed.selector)
                .await
                .map(|source| Reader::Mongo(source.limit(feed.batch_size)))
                .map_err(|e| fail(&e)),
            FeedKind::Postgres {
                table,
                id_column,
                doc_column,
            } => {
                let table = Table {
                    name: table.clone(),
                    id_column: id_column.clone(),
                    doc_column: doc_column.clone(),
                    slot: format!("c2s_{}", feed.id.to_ascii_lowercase()),
                };
                PostgresSource::connect(&feed.connection, table, &feed.selector)
                    .await
                    .map(|source| Reader::Postgres(source.limit(feed.batch_size)))
                    .map_err(|e| fail(&e))
            }
        }
    }

    /// Where a feed that was never read starts, when the source cannot give
    /// its history as changes and has it read from the front instead.
    pub async fn first_position(&self) -> Result<Option<String>, String> {
        match self {
            Reader::Couch(_) => Ok(None),
            Reader::Mongo(source) => source
                .first_position()
                .await
                .map(Some)
                .map_err(|e| e.to_string()),
            Reader::Postgres(source) => source
                .first_position()
                .await
                .map(Some)
                .map_err(|e| e.to_string()),
        }
    }

    pub fn report(self, status: Arc<Status>, feed: &str) -> Self {
        match self {
            Reader::Couch(source) => Reader::Couch(source.report(status, feed)),
            Reader::Mongo(source) => Reader::Mongo(source.report(status, feed)),
            Reader::Postgres(source) => Reader::Postgres(source.report(status, feed)),
        }
    }

    /// Follows the feed from after `since`.
    pub fn spawn(self, since: String, ahead: usize) -> Batches {
        match self {
            Reader::Couch(source) => source.spawn(since, ahead),
            Reader::Mongo(source) => source.spawn(since, ahead),
            Reader::Postgres(source) => source.spawn(since, ahead),
        }
    }

    /// Reads the feed from after `since` to where it ends now.
    pub fn spawn_to_end(self, since: String, ahead: usize) -> Batches {
        match self {
            Reader::Couch(source) => source.spawn_to_end(since, ahead),
            Reader::Mongo(source) => source.spawn_to_end(since, ahead),
            Reader::Postgres(source) => source.spawn_to_end(since, ahead),
        }
    }
}
