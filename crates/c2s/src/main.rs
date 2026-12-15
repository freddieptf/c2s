use std::{
    cmp::{max, min},
    env, fs,
    io::{Error, ErrorKind},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use c2s_sink::{config::Config, Remote, Sequence, Sink, View};
use c2s_engine_sqlite::{DbError, Sqlite};
use c2s_stream::{ChangesFeed, Client};
use env_logger::Env;
use log::{error, info};

struct Log {
    id: String,
    sequence: Sequence,
    feed: ChangesFeed,
    sink: Arc<Box<dyn Sink<Error = DbError>>>,
}

impl Log {
    fn new(
        id: String,
        sequence: Sequence,
        feed: ChangesFeed,
        sink: Arc<Box<dyn Sink<Error = DbError>>>,
        handlers: Vec<Handler>,
    ) -> Self {
        for handler in handlers {
            let barrier = sequence.clone();
            let sink = sink.clone();
            tokio::task::spawn(async move { handler.run(barrier.clone(), sink.clone()).await });
        }
        return Self {
            id,
            sequence,
            feed,
            sink,
        };
    }

    async fn run(&mut self) -> std::io::Result<()> {
        info!("log init: {}", self.id);
        loop {
            match self.feed.poll_changes().await {
                Ok(changes) => {
                    info!("commit {} changes", changes.changes.len());
                    let seq = self.sequence.load(Ordering::Relaxed) + 1;
                    self.sink
                        .log_change(&self.id, seq, &self.feed.id, changes)
                        .await
                        .map_err(|e| Error::new(ErrorKind::Other, e.to_string()))?;
                    self.sequence.store(seq, Ordering::Relaxed);
                    info!("commited!");
                }
                Err(err) => {
                    error!("failed to get changes {:?}", err);
                }
            }
        }
    }
}

struct Handler {
    feed_id: String,
    view: View,
    sequence: Sequence,
}

impl Handler {
    async fn run(&self, barrier: Sequence, state: Arc<Box<dyn Sink<Error = DbError>>>) {
        let name = &self.view.name;
        let mut backoff = 0;
        loop {
            tokio::time::sleep(Duration::from_secs(backoff)).await;
            if self.sequence.load(Ordering::Relaxed) < barrier.load(Ordering::Relaxed) {
                info!("{name}: catching up");
                let seq = self.sequence.load(Ordering::Relaxed) + 1;
                if let Err(err) = state.apply_changes(seq, &self.feed_id, &self.view).await {
                    error!("{name}: failed to apply changes: {err}...backing off");
                    backoff = min(max(backoff, 1) * 2, 60);
                    continue;
                }
                self.sequence.store(seq, Ordering::Relaxed);
                backoff = 0;
                info!("{name}: caught up!");
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let env = Env::default().filter_or("LOG_LEVEL", "trace");
    env_logger::init_from_env(env);

    let config: Config = serde_yml::from_str(&fs::read_to_string("./stream.yml")?)?;
    let views = config.views()?;

    let conn_str = match env::var("CONN_STR") {
        Ok(str) => str,
        Err(err) => {
            panic!("{}", err);
        }
    };

    let client: Arc<Box<dyn Remote<Error = reqwest::Error>>> =
        Arc::new(Box::new(Client::new(conn_str.to_string())));

    let sink: Arc<Box<dyn Sink<Error = DbError>>> = Arc::new(Box::new(
        Sqlite::new("db.sqlite", client.clone()).await.unwrap(),
    ));

    let log_sequence = Sequence::new(AtomicU64::from(
        sink.get_sequence(&config.id).await?.parse::<u64>()?,
    ));

    // Only one feed is polled so far.
    let [feed_config] = config.feeds.as_slice() else {
        return Err("exactly one feed is supported".into());
    };
    let feed = ChangesFeed::new(
        feed_config.id.clone(),
        client.clone(),
        Some(feed_config.selector.clone()),
        Some(sink.get_sequence(&feed_config.id).await?),
    );

    let mut handlers = vec![];
    for (feed_id, view) in views {
        sink.create_view(&view).await?;
        let applied = sink.applied_batch(&view.name).await?;
        handlers.push(Handler {
            feed_id,
            view,
            sequence: Sequence::new(AtomicU64::from(applied)),
        });
    }

    let mut log = Log::new(
        config.id.clone(),
        log_sequence,
        feed,
        sink.clone(),
        handlers,
    );
    log.run().await?;

    Ok(())
}
