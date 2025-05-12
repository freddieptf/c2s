use std::{
    collections::HashMap,
    sync::{atomic::Ordering, Arc},
};

use log::{error, info, warn};

use crate::{
    change_log::Sequence,
    state::{Col, Database},
};

pub struct Transformer {
    id: String,
    feed: String,
    fields: Vec<Col>,
    destination: String,
    sequence: Sequence,
    state: Arc<Box<dyn Database>>,
}

impl Transformer {
    pub fn new(
        id: String,
        feed: String,
        fields: HashMap<String, String>,
        destination: String,
        sequence: Sequence,
        state: Arc<Box<dyn Database>>,
    ) -> Self {
        let cols = fields
            .iter()
            .map(|(name, expr)| Col {
                name: name.clone(),
                expr: expr.clone(),
            })
            .collect();
        Self {
            id,
            feed,
            fields: cols,
            destination,
            sequence,
            state,
        }
    }

    async fn process_changes(&self, seq: u64) -> std::io::Result<()> {
        self.state
            .upsert("death_report", seq, &self.feed, &self.fields)
            .await
            .expect("could not process changes");
        Ok(())
    }

    pub async fn run(&self, barrier: Sequence) {
        self.state
            .create_table("death_report", &self.fields)
            .await
            .unwrap();
        loop {
            if self.sequence.load(Ordering::Relaxed) < barrier.load(Ordering::Relaxed) {
                info!("{}: catching up", &self.id);
                let seq = self.sequence.load(Ordering::Relaxed) + 1;
                if let Err(err) = self.state.cache_docs(seq, &self.feed).await {
                    warn!("failed to cache docs {:?}", err);
                    continue;
                }
                if let Err(err) = self.process_changes(seq).await {
                    error!("failed to process changes {:?}", err);
                }
                self.state
                    .set_sequence(&self.id, &seq.to_string())
                    .await
                    .unwrap();
                self.sequence.store(seq, Ordering::Relaxed);
                info!("{}: caught up!", &self.id);
            }
        }
    }
}
