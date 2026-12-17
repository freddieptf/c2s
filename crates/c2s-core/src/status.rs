//! What the running process knows about itself: how far each feed has got,
//! what each sink has taken, and what has gone wrong. The readers and the
//! sinks' workers report here, and the health and metrics pages read it.
//!
//! It holds counts and times only, never addresses, passwords or documents.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Default)]
pub struct FeedState {
    /// How many changes CouchDB said were left after the last answer.
    pub pending: Option<u64>,
    /// The last answer that was not an error.
    pub last_poll: Option<Instant>,
    /// Whether the last request failed.
    pub failing: bool,
    /// Requests that failed.
    pub errors: u64,
    /// The last batch applied.
    pub last_apply: Option<Instant>,
    pub documents: u64,
    pub batches: u64,
    /// Documents read so far by the job that reads the feed again, while one runs.
    pub backfill: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct SinkState {
    /// Rows sent and accepted.
    pub rows: u64,
    /// Deliveries that failed.
    pub failures: u64,
    /// Whether the last delivery failed.
    pub failing: bool,
    /// The last time the sink had everything it was owed.
    pub last_ok: Option<Instant>,
    /// Its worker has ended, which it only does by a bug.
    pub stopped: bool,
}

/// When something counts as wrong.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Limits {
    /// A feed is ready while it is at most this many changes behind.
    pub max_pending: u64,
    /// A feed that has neither answered nor applied anything for this long,
    /// or a sink with rows waiting that has taken nothing for this long, is stuck.
    pub stuck_after: Duration,
    /// How long a feed that has nothing new can go without an answer: the
    /// long poll, in which CouchDB holds the request open. A feed is only
    /// stuck once it is quiet for longer than this and `stuck_after`.
    pub poll: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_pending: 10_000,
            stuck_after: Duration::from_secs(300),
            poll: Duration::from_secs(30),
        }
    }
}

pub struct Status {
    started: Instant,
    feeds: Mutex<BTreeMap<String, FeedState>>,
    sinks: Mutex<BTreeMap<String, SinkState>>,
}

fn held<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(|e| e.into_inner())
}

impl Status {
    pub fn new<'a>(
        feeds: impl IntoIterator<Item = &'a str>,
        sinks: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        Self {
            started: Instant::now(),
            feeds: Mutex::new(
                feeds
                    .into_iter()
                    .map(|f| (f.to_string(), FeedState::default()))
                    .collect(),
            ),
            sinks: Mutex::new(
                sinks
                    .into_iter()
                    .map(|s| (s.to_string(), SinkState::default()))
                    .collect(),
            ),
        }
    }

    pub fn uptime(&self) -> Duration {
        self.started.elapsed()
    }

    fn feed<R>(&self, id: &str, change: impl FnOnce(&mut FeedState) -> R) -> R {
        change(held(&self.feeds).entry(id.to_string()).or_default())
    }

    fn sink<R>(&self, id: &str, change: impl FnOnce(&mut SinkState) -> R) -> R {
        change(held(&self.sinks).entry(id.to_string()).or_default())
    }

    /// CouchDB answered a request for changes.
    pub fn feed_polled(&self, id: &str, pending: Option<u64>) {
        self.feed(id, |f| {
            f.last_poll = Some(Instant::now());
            f.failing = false;
            f.pending = pending;
        });
    }

    pub fn feed_failed(&self, id: &str) {
        self.feed(id, |f| {
            f.failing = true;
            f.errors += 1;
        });
    }

    pub fn feed_applied(&self, id: &str, documents: usize) {
        self.feed(id, |f| {
            f.last_apply = Some(Instant::now());
            f.documents += documents as u64;
            f.batches += 1;
        });
    }

    pub fn backfill_started(&self, id: &str) {
        self.feed(id, |f| f.backfill = Some(0));
    }

    pub fn backfill_read(&self, id: &str, documents: usize) {
        self.feed(id, |f| {
            *f.backfill.get_or_insert(0) += documents as u64;
        });
    }

    pub fn backfill_ended(&self, id: &str) {
        self.feed(id, |f| f.backfill = None);
    }

    /// A sink took `rows` rows.
    pub fn sink_sent(&self, id: &str, rows: usize) {
        self.sink(id, |s| s.rows += rows as u64);
    }

    /// A sink has everything it was owed.
    pub fn sink_current(&self, id: &str) {
        self.sink(id, |s| {
            s.last_ok = Some(Instant::now());
            s.failing = false;
        });
    }

    pub fn sink_failed(&self, id: &str) {
        self.sink(id, |s| {
            s.failing = true;
            s.failures += 1;
        });
    }

    pub fn sink_stopped(&self, id: &str) {
        self.sink(id, |s| s.stopped = true);
    }

    pub fn feeds(&self) -> Vec<(String, FeedState)> {
        held(&self.feeds)
            .iter()
            .map(|(id, state)| (id.clone(), state.clone()))
            .collect()
    }

    pub fn sinks(&self) -> Vec<(String, SinkState)> {
        held(&self.sinks)
            .iter()
            .map(|(id, state)| (id.clone(), state.clone()))
            .collect()
    }

    /// Why the process is not fit to be relied on, if it is not. A sink that
    /// is behind but taking rows is fine. `waiting` is how many rows each
    /// sink is owed.
    pub fn problems(&self, limits: &Limits, waiting: &BTreeMap<String, u64>) -> Vec<String> {
        let mut problems = Vec::new();
        let now = Instant::now();
        let age = |at: Option<Instant>| at.map(|t| now.saturating_duration_since(t));
        for (id, feed) in self.feeds() {
            let Some(last_poll) = age(feed.last_poll) else {
                problems.push(format!("feed {id} has not been read yet"));
                continue;
            };
            if let Some(pending) = feed.pending.filter(|p| *p > limits.max_pending) {
                problems.push(format!("feed {id} is {pending} changes behind"));
            }
            let quiet = age(feed.last_apply).map_or(last_poll, |a| a.min(last_poll));
            if quiet > limits.stuck_after + limits.poll {
                problems.push(format!(
                    "feed {id} has had no answer from the database for {}s",
                    quiet.as_secs()
                ));
            }
        }
        for (id, sink) in self.sinks() {
            if sink.stopped {
                problems.push(format!("sink {id} has stopped"));
                continue;
            }
            let owed = waiting.get(&id).copied().unwrap_or(0);
            let since = age(sink.last_ok).unwrap_or_else(|| self.uptime());
            if owed > 0 && since > limits.stuck_after {
                problems.push(format!(
                    "sink {id} has {owed} rows waiting and has taken none for {}s",
                    since.as_secs()
                ));
            }
        }
        problems
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(stuck: u64) -> Limits {
        Limits {
            max_pending: 100,
            stuck_after: Duration::from_secs(stuck),
            poll: Duration::ZERO,
        }
    }

    fn none() -> BTreeMap<String, u64> {
        BTreeMap::new()
    }

    #[test]
    fn a_feed_is_not_ready_before_it_has_been_read() {
        let status = Status::new(["a"], []);
        let problems = status.problems(&limits(60), &none());
        assert_eq!(problems, ["feed a has not been read yet"]);
        status.feed_polled("a", Some(0));
        assert!(status.problems(&limits(60), &none()).is_empty());
    }

    #[test]
    fn a_feed_too_far_behind_is_not_ready_until_it_catches_up() {
        let status = Status::new(["a"], []);
        status.feed_polled("a", Some(500));
        let problems = status.problems(&limits(60), &none());
        assert_eq!(problems, ["feed a is 500 changes behind"]);
        status.feed_polled("a", Some(100));
        assert!(status.problems(&limits(60), &none()).is_empty());
        // CouchDB did not say: that is not a reason to refuse.
        status.feed_polled("a", None);
        assert!(status.problems(&limits(60), &none()).is_empty());
    }

    #[test]
    fn a_feed_with_no_answer_for_long_is_stuck() {
        let status = Status::new(["a"], []);
        status.feed_polled("a", Some(0));
        std::thread::sleep(Duration::from_millis(30));
        let stuck = limits(0);
        let problems = status.problems(
            &Limits {
                stuck_after: Duration::from_millis(10),
                ..stuck
            },
            &none(),
        );
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(
            problems[0].contains("feed a has had no answer"),
            "{problems:?}"
        );
        // Applying changes counts as being alive, even if requests wait.
        status.feed_applied("a", 5);
        let again = status.problems(
            &Limits {
                stuck_after: Duration::from_millis(10),
                ..stuck
            },
            &none(),
        );
        assert!(again.is_empty(), "{again:?}");
    }

    #[test]
    fn a_feed_with_nothing_new_is_not_stuck_while_its_long_poll_is_open() {
        let status = Status::new(["a"], []);
        status.feed_polled("a", Some(0));
        std::thread::sleep(Duration::from_millis(30));
        let quick = Limits {
            stuck_after: Duration::from_millis(10),
            poll: Duration::from_secs(30),
            ..limits(0)
        };
        assert!(status.problems(&quick, &none()).is_empty());
    }

    #[test]
    fn a_sink_is_stuck_only_with_rows_waiting_and_nothing_taken() {
        let status = Status::new([], ["s"]);
        let waiting = |n| BTreeMap::from([("s".to_string(), n)]);
        let quick = Limits {
            stuck_after: Duration::from_millis(10),
            max_pending: 1,
            poll: Duration::ZERO,
        };
        std::thread::sleep(Duration::from_millis(30));
        // Nothing owed: fine however long ago.
        assert!(status.problems(&quick, &waiting(0)).is_empty());
        let problems = status.problems(&quick, &waiting(7));
        assert_eq!(problems.len(), 1);
        assert!(
            problems[0].contains("sink s has 7 rows waiting"),
            "{problems:?}"
        );
        // Once it has everything, it is not stuck, and a long backlog that is
        // being taken is not either.
        status.sink_current("s");
        assert!(status
            .problems(
                &Limits {
                    stuck_after: Duration::from_secs(60),
                    ..quick
                },
                &waiting(7)
            )
            .is_empty());
    }

    #[test]
    fn a_stopped_sink_is_a_problem() {
        let status = Status::new([], ["s"]);
        status.sink_stopped("s");
        assert_eq!(
            status.problems(&limits(60), &none()),
            ["sink s has stopped"]
        );
    }

    #[test]
    fn counts_add_up() {
        let status = Status::new(["a"], ["s"]);
        status.feed_applied("a", 3);
        status.feed_applied("a", 4);
        status.feed_failed("a");
        status.backfill_started("a");
        status.backfill_read("a", 10);
        status.backfill_read("a", 5);
        let (_, feed) = status.feeds().remove(0);
        assert_eq!((feed.documents, feed.batches, feed.errors), (7, 2, 1));
        assert_eq!(feed.backfill, Some(15));
        status.backfill_ended("a");
        assert_eq!(status.feeds()[0].1.backfill, None);
        status.sink_sent("s", 4);
        status.sink_failed("s");
        status.sink_failed("s");
        let (_, sink) = status.sinks().remove(0);
        assert_eq!((sink.rows, sink.failures, sink.failing), (4, 2, true));
        status.sink_current("s");
        assert!(!status.sinks()[0].1.failing);
    }
}
