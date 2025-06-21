mod change_log;
mod state;
mod transformer;

use std::{
    env, fs,
    sync::{atomic::AtomicU64, Arc},
};

use change_log::{ChangesFeed, Client, Log, Sequence};
use env_logger::Env;
use regex::Regex;
use serde::Deserialize;
use state::{Aggregates, Column, Database, Sqlite, TableConfig};
use transformer::Transformer;

#[derive(Deserialize)]
struct FeedConfig {
    id: String,
    selector: String,
    fields: Vec<Column>,
}

#[derive(Deserialize)]
struct SinkConfig {
    id: String,
    name: Option<String>,
    pks: Option<Vec<String>>,
    fields: Option<Vec<String>>,
    aggregates: Option<Aggregates>,
}

#[derive(Deserialize)]
struct TransfomerConfig {
    feed: String,
    sink: Vec<SinkConfig>,
}

#[derive(Deserialize)]
struct Config {
    id: String,
    feed: Vec<FeedConfig>,
    transformer: Vec<TransfomerConfig>,
}

fn gen_table_config(fields: &Vec<Column>, sink_config: &SinkConfig) -> TableConfig {
    let name = sink_config.name.clone().unwrap_or(sink_config.id.clone());
    let (cols, pks) = match &sink_config.aggregates {
        Some(aggrs) => {
            let mut cols = Vec::new();
            cols.extend(aggrs.fields.clone());
            cols.extend(aggrs.group_by.clone());
            cols = cols
                .iter()
                .map(|col| {
                    let mut expr = col.expr.clone();
                    for table_field in fields {
                        let re = Regex::new(&format!(r"\b{}\b", &table_field.name)).unwrap();
                        expr = re.replace_all(&expr, &table_field.expr).to_string();
                    }
                    Column {
                        name: col.name.clone(),
                        expr,
                        r#type: col.r#type.clone(),
                    }
                })
                .collect();
            let pks = aggrs.group_by.iter().map(|f| f.name.clone()).collect();
            (cols, pks)
        }
        None => {
            let pks = sink_config.pks.clone().unwrap();
            let cols = fields
                .iter()
                .filter(|field| {
                    if let Some(sink_fields) = &sink_config.fields {
                        sink_fields.contains(&field.name)
                    } else {
                        true
                    }
                })
                .map(|i| i.clone())
                .collect();
            (cols, pks)
        }
    };

    TableConfig {
        name,
        cols,
        pks,
        aggr: sink_config.aggregates.clone(),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let env = Env::default().filter_or("LOG_LEVEL", "trace");
    env_logger::init_from_env(env);

    let config: Config = serde_yml::from_str(&fs::read_to_string("./src/stream.yml")?)?;
    let conn_str = env::var("CONN_STR").unwrap_or(
        "https://medic:password@192-168-100-2.local-ip.medicmobile.org:10443/medic".to_string(),
    );

    let client: Box<dyn state::Remote> = Box::new(Client::new(conn_str.to_string()));
    let client = Arc::new(client);

    let db = Sqlite::new("db.sqlite", client.clone()).await.unwrap();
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
    let feed_fields: Vec<Column> = config.feed[0].fields.clone();

    for tranformer in config.transformer {
        for handler in tranformer.sink {
            let state = state.clone();
            let barrier = log_sequence.clone();
            let handler_seq = state
                .get_sequence(&handler.id)
                .await
                .unwrap()
                .unwrap()
                .parse::<u64>()?;
            let handler_seq = Sequence::new(AtomicU64::from(handler_seq));

            let table_config = gen_table_config(&feed_fields, &handler);
            let handler = Transformer::new(
                handler.id.clone(),
                tranformer.feed.clone(),
                handler_seq,
                table_config,
                state,
            );
            tokio::task::spawn(async move { handler.run(barrier).await });
        }
    }

    let mut log = Log::new(config.id.clone(), log_sequence, feed, state.clone());
    log.run().await?;

    Ok(())
}
