use std::{
    cmp::{max, min},
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

use log::{error, info, warn};

use crate::{
    change_log::Sequence,
    state::{Database, TableConfig},
};

pub struct Transformer {
    id: String,
    feed: String,
    destination: TableConfig,
    sequence: Sequence,
    state: Arc<Box<dyn Database>>,
}

impl Transformer {
    pub fn new(
        id: String,
        feed: String,
        sequence: Sequence,
        destination: TableConfig,
        state: Arc<Box<dyn Database>>,
    ) -> Self {
        Self {
            id,
            feed,
            destination,
            sequence,
            state,
        }
    }

    pub async fn run(&self, barrier: Sequence) {
        self.state
            .create_table(&self.destination)
            .await
            .expect(&format!("could not setup sink {}", self.id.clone()));
        let mut backoff = 0;
        loop {
            tokio::time::sleep(Duration::from_secs(backoff)).await;
            if self.sequence.load(Ordering::Relaxed) < barrier.load(Ordering::Relaxed) {
                info!("{}: catching up", &self.id);
                let seq = self.sequence.load(Ordering::Relaxed) + 1;
                if let Err(err) = self
                    .state
                    .apply_changes(&self.id, seq, &self.feed, &self.destination)
                    .await
                {
                    error!(
                        "{}: failed to apply changes: {}...backing off",
                        self.id, err
                    );
                    backoff = min(max(backoff, 1) * 2, 60);
                    continue;
                }
                self.sequence.store(seq, Ordering::Relaxed);
                backoff = 0;
                info!("{}: caught up!", &self.id);
            }
        }
    }
}
