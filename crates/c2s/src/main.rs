use std::{env, fs, process::ExitCode, sync::Arc};

use c2s_core::{Batch, Sink, Status};
use c2s_engine::config::{Config, Feed, SinkKind};
use c2s_engine::Engine;
#[cfg(feature = "duckdb")]
use c2s_sink_duckdb::DuckDbSink;
use c2s_sink_mysql::MySqlSink;
use c2s_sink_postgres::PostgresSink;
use c2s_sink_sqlite::SqliteSink;
use cli::Command;
use env_logger::Env;
use log::{error, info};
use reader::Reader;
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinSet;

mod cli;
mod http;
mod reader;
mod report;

async fn open_sink(kind: &SinkKind) -> Result<Arc<dyn Sink>, String> {
    match kind {
        SinkKind::Sqlite { path } => Ok(Arc::new(
            SqliteSink::open(path).await.map_err(|e| e.to_string())?,
        )),
        #[cfg(feature = "duckdb")]
        SinkKind::DuckDb { path } => Ok(Arc::new(
            DuckDbSink::open(path).await.map_err(|e| e.to_string())?,
        )),
        #[cfg(not(feature = "duckdb"))]
        SinkKind::DuckDb { .. } => {
            Err("this build has no DuckDB support, build it with the `duckdb` feature".into())
        }
        SinkKind::MySql { connection } => Ok(Arc::new(
            MySqlSink::connect(connection.clone())
                .await
                .map_err(|e| e.to_string())?,
        )),
        SinkKind::Postgres { connection, schema } => Ok(Arc::new(
            PostgresSink::connect(connection.clone(), schema)
                .await
                .map_err(|e| e.to_string())?,
        )),
    }
}

async fn run() -> Result<(), String> {
    let (path, reprocess) = match cli::parse(env::args().skip(1))? {
        Command::Help => {
            println!("{}", cli::USAGE);
            return Ok(());
        }
        Command::Version => {
            println!("c2s {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Command::Run { config, reprocess } => (config, reprocess),
    };
    let text = fs::read_to_string(&path).map_err(|e| format!("cannot read {path}: {e}"))?;
    let config = Config::parse(&text).map_err(|e| format!("{path}: {e}"))?;

    let engine = Arc::new(
        Engine::open(config.clone())
            .await
            .map_err(|e| e.to_string())?,
    );

    for feed in &reprocess {
        match engine.reprocess(feed).await.map_err(|e| e.to_string())? {
            true => info!("feed {feed} will be read again from the start, in the background"),
            false => info!("feed {feed} has not been read yet, so there is nothing to read again"),
        }
    }

    for sink in &config.sinks {
        let opened = open_sink(&sink.kind)
            .await
            .map_err(|e| format!("sink {}: {e}", sink.id))?;
        engine.spawn_delivery(sink.id.clone(), opened);
    }

    let mut tasks = JoinSet::new();
    if let Some(page) = &config.http {
        let listener = tokio::net::TcpListener::bind(page.listen)
            .await
            .map_err(|e| format!("http: cannot listen on {}: {e}", page.listen))?;
        let monitor = Arc::new(http::Monitor {
            engine: engine.clone(),
            status: engine.status(),
            limits: page.limits,
            wait: report::ENGINE_WAIT,
        });
        tasks.spawn(http::serve(listener, monitor));
    }
    for feed in &config.feeds {
        // A source that cannot give its history as changes has it read from
        // the front, as a job, from the first run on.
        if engine
            .seq(&feed.id)
            .await
            .map_err(|e| e.to_string())?
            .is_none()
        {
            let first = Reader::open(feed).await?.first_position().await;
            if let Some(position) = first.map_err(|e| format!("feed {}: {e}", feed.id))? {
                engine
                    .begin(&feed.id, &position)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        tasks.spawn(follow(engine.clone(), feed.clone()));
        if let Some(since) = engine.backfill(&feed.id).await.map_err(|e| e.to_string())? {
            tasks.spawn(read_again(engine.clone(), feed.clone(), since));
        }
    }
    // The tasks that follow a feed do not end. One that fails stops everything.
    while let Some(done) = tasks.join_next().await {
        done.map_err(|e| e.to_string())??;
    }
    Ok::<(), String>(())
}

/// Applies the changes of a feed as they come.
async fn follow(engine: Arc<Engine>, feed: Feed) -> Result<(), String> {
    let id = feed.id.clone();
    let since = engine
        .seq(&id)
        .await
        .map_err(|e| e.to_string())?
        .unwrap_or_else(|| "0".into());
    let status: Arc<Status> = engine.status();
    let source = Reader::open(&feed).await?.report(status.clone(), &id);
    let confirmer = source.confirmer();
    let (mut batches, _task) = source.spawn(since.clone(), ahead(feed.batch_size));
    info!("feed {id} starts at {since}");
    while let Some(batch) = batches.recv().await {
        let batch = coalesce(batch, &mut batches);
        let count = batch.changes.len();
        // A batch that cannot be applied is not skipped: stopping is
        // safer than losing changes.
        let number = engine
            .apply_batch(&id, &batch)
            .await
            .map_err(|e| format!("feed {id}: {e}"))?;
        if let Some(confirmer) = &confirmer {
            confirmer.done(&batch.seq).await;
        }
        status.feed_applied(&id, count);
        info!("feed {id}: applied {count} changes as batch {number}");
    }
    Err(format!("feed {id}: the source stopped"))
}

/// The most changes that waiting batches are put together up to.
const COALESCE_UP_TO: usize = 5_000;

/// How many batches a reader may be ahead of the engine. Several waiting
/// batches are put together, so a queue too short gives little to put
/// together. It holds about [`COALESCE_UP_TO`] changes at most, which is what
/// bounds the memory, and 2 to 16 batches.
fn ahead(batch_size: u32) -> usize {
    (COALESCE_UP_TO / batch_size.max(1) as usize).clamp(2, 16)
}

/// Puts batches that are already waiting together with this one, up to
/// [`COALESCE_UP_TO`] changes, so that many small ones, as when catching up,
/// are applied as one. Each batch costs a fixed amount besides its changes.
/// The changes stay in order, a later change to a document replaces an
/// earlier one as it would have, and the position is the last one's.
fn coalesce(mut batch: Batch, waiting: &mut Receiver<Batch>) -> Batch {
    while batch.changes.len() < COALESCE_UP_TO {
        let Ok(next) = waiting.try_recv() else { break };
        batch.changes.extend(next.changes);
        batch.seq = next.seq;
    }
    batch
}

/// Reads a feed again from where the job left off to where the feed ends,
/// next to the reader that follows it.
async fn read_again(engine: Arc<Engine>, feed: Feed, since: String) -> Result<(), String> {
    let id = feed.id.clone();
    let status = engine.status();
    let (mut batches, _task) = Reader::open(&feed).await?.spawn_to_end(since.clone(), 2);
    status.backfill_started(&id);
    info!("feed {id}: reading it again from {since}, next to the reader that follows it");
    while let Some(batch) = batches.recv().await {
        let count = batch.changes.len();
        engine
            .apply_backfill(&id, &batch)
            .await
            .map_err(|e| format!("feed {id}: {e}"))?;
        status.backfill_read(&id, count);
        info!("feed {id}: read {count} documents again");
    }
    let purged = engine
        .finish_backfill(&id)
        .await
        .map_err(|e| format!("feed {id}: {e}"))?;
    status.backfill_ended(&id);
    if purged > 0 {
        info!("feed {id}: removed {purged} documents that are no longer in the database");
    }
    info!("feed {id}: finished reading it again");
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    env_logger::Builder::from_env(Env::default().default_filter_or("info")).init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use c2s_core::DocChange;

    fn batch(seq: &str, ids: &[&str]) -> Batch {
        Batch {
            seq: seq.into(),
            changes: ids
                .iter()
                .map(|id| DocChange {
                    id: id.to_string(),
                    rev: "1-x".into(),
                    deleted: false,
                    doc: Default::default(),
                })
                .collect(),
        }
    }

    fn ids(batch: &Batch) -> Vec<&str> {
        batch.changes.iter().map(|c| c.id.as_str()).collect()
    }

    #[test]
    fn the_queue_is_as_deep_as_the_batch_size_allows() {
        assert_eq!(ahead(100), 16);
        assert_eq!(ahead(1000), 5);
        assert_eq!(ahead(5000), 2);
        assert_eq!(ahead(50_000), 2);
    }

    #[tokio::test]
    async fn waiting_batches_are_put_together_in_order() {
        let (send, mut receive) = tokio::sync::mpsc::channel(8);
        for b in [batch("2", &["b", "c"]), batch("3", &["a"]), batch("4", &[])] {
            send.send(b).await.unwrap();
        }
        let first = coalesce(batch("1", &["a"]), &mut receive);
        assert_eq!(ids(&first), ["a", "b", "c", "a"]);
        assert_eq!(first.seq, "4");
        // Nothing waits any more, so nothing is held back for more.
        assert!(receive.try_recv().is_err());
        let alone = coalesce(batch("5", &["x"]), &mut receive);
        assert_eq!((ids(&alone), alone.seq.as_str()), (vec!["x"], "5"));
    }

    #[tokio::test]
    async fn batches_are_put_together_only_up_to_a_limit() {
        let (send, mut receive) = tokio::sync::mpsc::channel(8);
        let many: Vec<String> = (0..COALESCE_UP_TO).map(|i| format!("d{i}")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        send.send(batch("2", &["late"])).await.unwrap();
        // Already at the limit: the waiting batch is left for the next round.
        let got = coalesce(batch("1", &many), &mut receive);
        assert_eq!(got.changes.len(), COALESCE_UP_TO);
        assert_eq!(got.seq, "1");
        assert_eq!(receive.try_recv().unwrap().seq, "2");
    }
}
