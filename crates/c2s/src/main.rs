use std::{env, fs, process::ExitCode, sync::Arc};

use c2s_core::Sink;
use c2s_engine::config::{Config, SinkKind};
use c2s_engine::Engine;
#[cfg(feature = "duckdb")]
use c2s_sink_duckdb::DuckDbSink;
use c2s_sink_postgres::PostgresSink;
use c2s_sink_sqlite::SqliteSink;
use c2s_source::CouchSource;
use env_logger::Env;
use log::{error, info};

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
        SinkKind::Postgres {
            url_env,
            schema,
            ca_file,
        } => {
            let url = env::var(url_env).map_err(|_| format!("{url_env} is not set"))?;
            Ok(Arc::new(
                PostgresSink::connect(&url, schema, ca_file.as_deref())
                    .await
                    .map_err(|e| e.to_string())?,
            ))
        }
    }
}

async fn run() -> Result<(), String> {
    // `c2s [config] [--reprocess <feed>]...`
    let mut args = env::args().skip(1);
    let mut path = None;
    let mut reprocess = vec![];
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--reprocess" => {
                reprocess.push(args.next().ok_or("--reprocess needs a feed id")?);
            }
            _ => path = Some(arg),
        }
    }
    let path = path.unwrap_or_else(|| "stream.yml".into());
    let text = fs::read_to_string(&path).map_err(|e| format!("cannot read {path}: {e}"))?;
    let config = Config::parse(&text).map_err(|e| format!("{path}: {e}"))?;

    let engine = Arc::new(
        Engine::open(config.clone())
            .await
            .map_err(|e| e.to_string())?,
    );

    for feed in &reprocess {
        engine.reprocess(feed).await.map_err(|e| e.to_string())?;
        info!("feed {feed} will be read again from the start");
    }

    for sink in &config.sinks {
        let opened = open_sink(&sink.kind)
            .await
            .map_err(|e| format!("sink {}: {e}", sink.id))?;
        engine.spawn_delivery(sink.id.clone(), opened);
    }

    let mut feeds = Vec::new();
    for feed in &config.feeds {
        let since = engine
            .seq(&feed.id)
            .await
            .map_err(|e| e.to_string())?
            .unwrap_or_else(|| "0".into());
        // The address holds a password, so it comes from the environment.
        let url_env = feed.url_env.as_deref().unwrap_or("CONN_STR");
        let conn =
            env::var(url_env).map_err(|_| format!("feed {}: {url_env} is not set", feed.id))?;
        let source = CouchSource::new(&conn, &feed.selector)
            .map_err(|e| format!("feed {}: {e}", feed.id))?
            .limit(feed.batch_size);
        let (mut batches, _task) = source.spawn(since.clone(), 2);
        info!("feed {} starts at {since}", feed.id);
        let engine = engine.clone();
        let id = feed.id.clone();
        feeds.push(tokio::spawn(async move {
            while let Some(batch) = batches.recv().await {
                let count = batch.changes.len();
                // A batch that cannot be applied is not skipped: stopping is
                // safer than losing changes.
                let number = engine
                    .apply_batch(&id, &batch)
                    .await
                    .map_err(|e| format!("feed {id}: {e}"))?;
                info!("feed {id}: applied {count} changes as batch {number}");
            }
            Err(format!("feed {id}: the source stopped"))
        }));
    }

    for feed in feeds {
        feed.await.map_err(|e| e.to_string())??;
    }
    Ok::<(), String>(())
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
