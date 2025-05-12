mod change_log;
mod state;
mod transformer;

use std::{
    collections::HashMap,
    env, fs,
    sync::{atomic::AtomicU64, Arc},
};

use change_log::{ChangesFeed, Client, Log, Sequence};
use env_logger::Env;
use rusqlite::Connection;
use serde::Deserialize;
use state::{Database, Sqlite};
use transformer::Transformer;

#[derive(Deserialize)]
struct FeedConfig {
    id: String,
    selector: String,
}

#[derive(Deserialize)]
struct HandlerConfig {
    id: String,
    destination: String,
}

#[derive(Deserialize)]
struct TransfomerConfig {
    feed: String,
    fields: HashMap<String, String>,
    handler: Vec<HandlerConfig>,
}

#[derive(Deserialize)]
struct Config {
    id: String,
    feed: Vec<FeedConfig>,
    transformer: Vec<TransfomerConfig>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let env = Env::default().filter_or("LOG_LEVEL", "trace");
    env_logger::init_from_env(env);

    let config: Config = serde_yml::from_str(&fs::read_to_string("./src/stream.yml")?)?;
    let conn_str = env::var("CONN_STR").unwrap_or(
        "https://medic:password@192-168-100-2.local-ip.medicmobile.org:10443/medic".to_string(),
    );
    let conn = Connection::open("db.sqlite")?;
    let client = Arc::new(Client::new(conn_str.to_string()));
    let db = Sqlite::init(conn, client.clone()).await.unwrap();
    let state: Arc<Box<dyn Database>> = Arc::new(Box::new(db));

    let log_sequence: u64 = state
        .get_sequence(&config.id)
        .await
        .unwrap()
        .unwrap()
        .parse::<u64>()?;

    let log_sequence = Sequence::new(AtomicU64::from(log_sequence));
    let feed = ChangesFeed::new(
        config.feed[0].id.clone(),
        client.clone(),
        Some(config.feed[0].selector.clone()),
        Some(
            state
                .get_sequence(&config.feed[0].id)
                .await
                .unwrap()
                .unwrap(),
        ),
    );

    for tranformer in config.transformer {
        for handler in tranformer.handler {
            let state = state.clone();
            let barrier = log_sequence.clone();
            let handler_seq = state
                .get_sequence(&handler.id)
                .await
                .unwrap()
                .unwrap()
                .parse::<u64>()?;

            let handler = Transformer::new(
                handler.id,
                tranformer.feed.clone(),
                tranformer.fields.clone(),
                handler.destination,
                Sequence::new(AtomicU64::from(handler_seq)),
                state,
            );
            tokio::task::spawn(async move { handler.run(barrier).await });
        }
    }

    let mut log = Log::new(config.id.clone(), log_sequence, feed, state.clone());
    log.run().await?;

    Ok(())
}
