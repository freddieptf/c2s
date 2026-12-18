use std::{env, fs, process::ExitCode, sync::Arc};

use c2s_core::{Sink, Status};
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
    let (mut batches, _task) = source.spawn(since.clone(), 2);
    info!("feed {id} starts at {since}");
    while let Some(batch) = batches.recv().await {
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
