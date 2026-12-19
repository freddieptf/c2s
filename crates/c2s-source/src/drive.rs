//! The loops that read a source in the background, which every source shares:
//! they retry what fails with a growing pause, and never ask a source that
//! has nothing new more often than its idle gap.

use crate::Timing;
use c2s_core::Batch;
use log::{error, warn};
use std::fmt::Display;
use std::future::Future;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// What a source gives the loops: how to fetch, and what to do after a
/// failure.
pub trait Poll: Send + Sync + 'static {
    type Error: Display + Send;
    /// What the log says when `scan` fails, before the pause.
    const SCAN_FAILED: &'static str;
    /// The same for `changes`.
    const FOLLOW_FAILED: &'static str;

    fn timing(&self) -> &Timing;
    /// The changes after `since`, waiting for some if there are none yet.
    fn changes(&self, since: &str) -> impl Future<Output = Result<Batch, Self::Error>> + Send;
    /// The changes after `since` that exist now, without waiting. An empty
    /// batch is the end.
    fn scan(&self, since: &str) -> impl Future<Output = Result<Batch, Self::Error>> + Send;
    /// Notes a failure, for the status.
    fn failed(&self);
    /// Gets what a failure may have broken, such as a connection or
    /// credentials, ready again.
    fn reload(&self) -> impl Future<Output = ()> + Send;
    /// A request found nothing. `since` is where it ended, and `sent` the
    /// `seq` of the last batch with changes that was given out (empty if
    /// none was).
    fn idle(&self, _since: &str, _sent: &str) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// Waits out a failure and gets ready to try again.
async fn failed<P: Poll>(poll: &P, what: &str, err: P::Error, backoff: &mut Duration) {
    poll.failed();
    warn!("{what}, retrying in {backoff:?}: {err}");
    tokio::time::sleep(*backoff).await;
    poll.reload().await;
    *backoff = (*backoff * 2).min(poll.timing().retry_max);
}

/// Reads up to where the source ends now, up to `ahead` batches before the
/// consumer takes them. The channel closes at the end, and changes made later
/// are left to whoever follows. Failures are retried forever.
pub fn read_to_end<P: Poll>(
    poll: P,
    since: String,
    ahead: usize,
) -> (mpsc::Receiver<Batch>, JoinHandle<()>) {
    let (sender, receiver) = mpsc::channel(ahead.max(1));
    let task = tokio::spawn(async move {
        let mut since = since;
        let mut backoff = poll.timing().retry_initial;
        loop {
            match poll.scan(&since).await {
                Ok(batch) if batch.changes.is_empty() => return,
                Ok(batch) => {
                    backoff = poll.timing().retry_initial;
                    since = batch.seq.clone();
                    if sender.send(batch).await.is_err() {
                        return;
                    }
                }
                Err(err) => failed(&poll, P::SCAN_FAILED, err, &mut backoff).await,
            }
        }
    });
    (receiver, task)
}

/// Follows the source, up to `ahead` batches before the consumer takes them,
/// starting after `since`. Failures are retried forever. The task ends when
/// the receiver is dropped.
pub fn follow<P: Poll>(
    poll: P,
    since: String,
    ahead: usize,
) -> (mpsc::Receiver<Batch>, JoinHandle<()>) {
    let (sender, receiver) = mpsc::channel(ahead.max(1));
    let task = tokio::spawn(async move {
        let mut since = since;
        let mut sent = String::new();
        let mut backoff = poll.timing().retry_initial;
        while !sender.is_closed() {
            let started = Instant::now();
            match poll.changes(&since).await {
                Ok(batch) if batch.changes.is_empty() => {
                    backoff = poll.timing().retry_initial;
                    since = batch.seq;
                    poll.idle(&since, &sent).await;
                    // A server that ignores the timeout must not be hammered.
                    let idle_gap = poll.timing().idle_gap;
                    if started.elapsed() < idle_gap {
                        tokio::time::sleep_until(started + idle_gap).await;
                    }
                }
                Ok(batch) => {
                    backoff = poll.timing().retry_initial;
                    since = batch.seq.clone();
                    sent = batch.seq.clone();
                    if sender.send(batch).await.is_err() {
                        return;
                    }
                }
                Err(err) => failed(&poll, P::FOLLOW_FAILED, err, &mut backoff).await,
            }
        }
        error!("reader stopped: nobody is listening");
    });
    (receiver, task)
}
