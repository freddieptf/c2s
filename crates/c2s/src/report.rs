//! The text of the health and metrics pages.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::time::{Duration, Instant};

use c2s_core::{Limits, Status};
use c2s_engine::Metrics;

type Sample<'a> = (Vec<(&'a str, &'a str)>, f64);

/// One metric: its name, kind and help, and a value for each set of labels.
struct Family<'a> {
    name: &'a str,
    kind: &'a str,
    help: &'a str,
    samples: Vec<Sample<'a>>,
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn render(families: &[Family]) -> String {
    let mut out = String::new();
    for family in families.iter().filter(|f| !f.samples.is_empty()) {
        let _ = writeln!(out, "# HELP {} {}", family.name, family.help);
        let _ = writeln!(out, "# TYPE {} {}", family.name, family.kind);
        for (labels, value) in &family.samples {
            let labels = labels
                .iter()
                .map(|(k, v)| format!("{k}=\"{}\"", escape(v)))
                .collect::<Vec<_>>()
                .join(",");
            match labels.is_empty() {
                true => writeln!(out, "{} {value}", family.name),
                false => writeln!(out, "{}{{{labels}}} {value}", family.name),
            }
            .expect("a string takes writes");
        }
    }
    out
}

fn seconds(since: Option<Instant>) -> Option<f64> {
    since.map(|t| t.elapsed().as_secs_f64())
}

/// A sample for each named count, labelled with `label`.
fn named<'a>(rows: &'a [(String, u64)], label: &'static str) -> Vec<Sample<'a>> {
    rows.iter()
        .map(|(name, n)| (vec![(label, name.as_str())], *n as f64))
        .collect()
}

/// The metrics in the Prometheus text format.
pub fn metrics(status: &Status, held: &Metrics, limits: &Limits, version: &str) -> String {
    let feeds = status.feeds();
    let sinks = status.sinks();
    let problems = problems(status, held, limits);
    let ready = f64::from(problems.is_empty());

    // Each feed or sink gives one sample per family, if it has a value.
    let by_feed = |value: &dyn Fn(&c2s_core::FeedState) -> Option<f64>| {
        feeds
            .iter()
            .filter_map(|(id, f)| Some((vec![("feed", id.as_str())], value(f)?)))
            .collect::<Vec<_>>()
    };
    let by_sink = |value: &dyn Fn(&c2s_core::SinkState) -> Option<f64>| {
        sinks
            .iter()
            .filter_map(|(id, s)| Some((vec![("sink", id.as_str())], value(s)?)))
            .collect::<Vec<_>>()
    };
    let owed = |value: &dyn Fn(&c2s_engine::Owed) -> u64| {
        held.owed
            .iter()
            .map(|o| {
                (
                    vec![("sink", o.sink.as_str()), ("view", o.view.as_str())],
                    value(o) as f64,
                )
            })
            .collect::<Vec<_>>()
    };
    let stuck: Vec<String> = problems.to_vec();
    let is_stuck =
        |id: &str| f64::from(stuck.iter().any(|p| p.starts_with(&format!("sink {id} "))));

    render(&[
        Family {
            name: "c2s_build_info",
            kind: "gauge",
            help: "The version that runs.",
            samples: vec![(vec![("version", version)], 1.0)],
        },
        Family {
            name: "c2s_uptime_seconds",
            kind: "gauge",
            help: "Seconds since the process started.",
            samples: vec![(vec![], status.uptime().as_secs_f64())],
        },
        Family {
            name: "c2s_ready",
            kind: "gauge",
            help: "1 when the readiness page says ready.",
            samples: vec![(vec![], ready)],
        },
        Family {
            name: "c2s_batch",
            kind: "counter",
            help: "The number of the latest batch applied.",
            samples: vec![(vec![], held.batch as f64)],
        },
        Family {
            name: "c2s_feed_pending_changes",
            kind: "gauge",
            help: "Changes CouchDB had left after the last answer.",
            samples: by_feed(&|f| f.pending.map(|p| p as f64)),
        },
        Family {
            name: "c2s_feed_documents_total",
            kind: "counter",
            help: "Changes applied from the feed.",
            samples: by_feed(&|f| Some(f.documents as f64)),
        },
        Family {
            name: "c2s_feed_batches_total",
            kind: "counter",
            help: "Batches applied from the feed.",
            samples: by_feed(&|f| Some(f.batches as f64)),
        },
        Family {
            name: "c2s_feed_errors_total",
            kind: "counter",
            help: "Requests to CouchDB that failed.",
            samples: by_feed(&|f| Some(f.errors as f64)),
        },
        Family {
            name: "c2s_feed_failing",
            kind: "gauge",
            help: "1 while the last request to CouchDB failed.",
            samples: by_feed(&|f| Some(f64::from(f.failing))),
        },
        Family {
            name: "c2s_feed_last_answer_seconds",
            kind: "gauge",
            help: "Seconds since CouchDB last answered.",
            samples: by_feed(&|f| seconds(f.last_poll)),
        },
        Family {
            name: "c2s_feed_last_apply_seconds",
            kind: "gauge",
            help: "Seconds since a batch of the feed was last applied.",
            samples: by_feed(&|f| seconds(f.last_apply)),
        },
        Family {
            name: "c2s_feed_backfill_running",
            kind: "gauge",
            help: "1 while the feed is being read again.",
            samples: by_feed(&|f| Some(f64::from(f.backfill.is_some()))),
        },
        Family {
            name: "c2s_feed_backfill_documents",
            kind: "gauge",
            help: "Documents the job that reads the feed again has read so far.",
            samples: by_feed(&|f| f.backfill.map(|n| n as f64)),
        },
        Family {
            name: "c2s_sink_rows_total",
            kind: "counter",
            help: "Rows sent to the sink and accepted.",
            samples: by_sink(&|s| Some(s.rows as f64)),
        },
        Family {
            name: "c2s_sink_failures_total",
            kind: "counter",
            help: "Deliveries to the sink that failed.",
            samples: by_sink(&|s| Some(s.failures as f64)),
        },
        Family {
            name: "c2s_sink_failing",
            kind: "gauge",
            help: "1 while the last delivery to the sink failed.",
            samples: by_sink(&|s| Some(f64::from(s.failing))),
        },
        Family {
            name: "c2s_sink_stuck",
            kind: "gauge",
            help: "1 when the sink is owed rows and has taken none for too long.",
            samples: sinks
                .iter()
                .map(|(id, _)| (vec![("sink", id.as_str())], is_stuck(id)))
                .collect(),
        },
        Family {
            name: "c2s_sink_current_seconds",
            kind: "gauge",
            help: "Seconds since the sink last had everything it was owed.",
            samples: by_sink(&|s| seconds(s.last_ok)),
        },
        Family {
            name: "c2s_sink_owed_rows",
            kind: "gauge",
            help: "Changed rows of the view that the sink has not taken.",
            samples: owed(&|o| o.rows),
        },
        Family {
            name: "c2s_sink_owed_batches",
            kind: "gauge",
            help: "Batches with changes to the view that the sink has not taken.",
            samples: owed(&|o| o.batches),
        },
        Family {
            name: "c2s_source_rows",
            kind: "gauge",
            help: "Rows stored for the source.",
            samples: named(&held.sources, "source"),
        },
        Family {
            name: "c2s_view_rows",
            kind: "gauge",
            help: "Rows in the view.",
            samples: named(&held.views, "view"),
        },
        Family {
            name: "c2s_outbox_rows",
            kind: "gauge",
            help: "Changed rows of the view kept for sinks that have not taken them.",
            samples: named(&held.outbox, "view"),
        },
    ])
}

/// Why the process is not ready, if it is not.
pub fn problems(status: &Status, held: &Metrics, limits: &Limits) -> Vec<String> {
    let mut waiting: BTreeMap<String, u64> = BTreeMap::new();
    for owed in &held.owed {
        *waiting.entry(owed.sink.clone()).or_default() += owed.rows;
    }
    status.problems(limits, &waiting)
}

/// The text of a page that says whether the process is ready.
pub fn readiness(problems: &[String]) -> String {
    match problems.is_empty() {
        true => "ready\n".into(),
        false => format!(
            "not ready:\n{}\n",
            problems
                .iter()
                .map(|p| format!("- {p}"))
                .collect::<Vec<_>>()
                .join("\n")
        ),
    }
}

/// Waits that are long enough for a busy engine, and not forever.
pub const ENGINE_WAIT: Duration = Duration::from_secs(10);

#[cfg(test)]
mod tests {
    use super::*;
    use c2s_engine::Owed;

    fn held() -> Metrics {
        Metrics {
            batch: 7,
            sources: vec![("item".into(), 12)],
            views: vec![("items".into(), 12)],
            outbox: vec![("items".into(), 3)],
            owed: vec![Owed {
                sink: "s".into(),
                view: "items".into(),
                batches: 2,
                rows: 3,
            }],
        }
    }

    fn lines(text: &str) -> Vec<&str> {
        text.lines().filter(|l| !l.starts_with('#')).collect()
    }

    #[test]
    fn metrics_have_the_documented_names_and_labels() {
        let status = Status::new(["main"], ["s"]);
        status.feed_polled("main", Some(5));
        status.feed_applied("main", 40);
        status.sink_sent("s", 9);
        let text = metrics(&status, &held(), &Limits::default(), "1.2.3");
        let lines = lines(&text);
        for expected in [
            "c2s_build_info{version=\"1.2.3\"} 1",
            "c2s_ready 1",
            "c2s_batch 7",
            "c2s_feed_pending_changes{feed=\"main\"} 5",
            "c2s_feed_documents_total{feed=\"main\"} 40",
            "c2s_feed_batches_total{feed=\"main\"} 1",
            "c2s_feed_failing{feed=\"main\"} 0",
            "c2s_feed_backfill_running{feed=\"main\"} 0",
            "c2s_sink_rows_total{sink=\"s\"} 9",
            "c2s_sink_stuck{sink=\"s\"} 0",
            "c2s_sink_owed_rows{sink=\"s\",view=\"items\"} 3",
            "c2s_sink_owed_batches{sink=\"s\",view=\"items\"} 2",
            "c2s_source_rows{source=\"item\"} 12",
            "c2s_view_rows{view=\"items\"} 12",
            "c2s_outbox_rows{view=\"items\"} 3",
        ] {
            assert!(lines.contains(&expected), "{expected}\n{text}");
        }
        // Every family has its help and type, and nothing is made up for
        // values that are not known yet.
        assert!(text.contains("# TYPE c2s_feed_documents_total counter"));
        assert!(!text.contains("c2s_feed_backfill_documents"));
        assert!(!text.contains("c2s_sink_current_seconds"));
    }

    #[test]
    fn a_feed_not_read_yet_makes_it_not_ready() {
        let status = Status::new(["main"], []);
        let text = metrics(&status, &Metrics::default(), &Limits::default(), "1");
        assert!(lines(&text).contains(&"c2s_ready 0"), "{text}");
        assert!(!text.contains("c2s_feed_pending_changes"));
        let found = problems(&status, &Metrics::default(), &Limits::default());
        assert_eq!(found, ["feed main has not been read yet"]);
        assert_eq!(
            readiness(&found),
            "not ready:\n- feed main has not been read yet\n"
        );
        assert_eq!(readiness(&[]), "ready\n");
    }

    #[test]
    fn a_backfill_shows_its_progress_and_does_not_make_it_unready() {
        let status = Status::new(["main"], []);
        status.feed_polled("main", Some(0));
        status.backfill_started("main");
        status.backfill_read("main", 250);
        let text = metrics(&status, &Metrics::default(), &Limits::default(), "1");
        let lines = lines(&text);
        assert!(lines.contains(&"c2s_feed_backfill_running{feed=\"main\"} 1"));
        assert!(lines.contains(&"c2s_feed_backfill_documents{feed=\"main\"} 250"));
        assert!(lines.contains(&"c2s_ready 1"));
    }

    #[test]
    fn a_stuck_sink_is_marked() {
        let status = Status::new([], ["s"]);
        std::thread::sleep(Duration::from_millis(30));
        let limits = Limits {
            stuck_after: Duration::from_millis(10),
            ..Limits::default()
        };
        let text = metrics(&status, &held(), &limits, "1");
        let lines = lines(&text);
        assert!(lines.contains(&"c2s_sink_stuck{sink=\"s\"} 1"), "{text}");
        assert!(lines.contains(&"c2s_ready 0"));
    }

    #[test]
    fn label_values_are_escaped() {
        let status = Status::new(["a\"b"], []);
        let text = metrics(&status, &Metrics::default(), &Limits::default(), "1");
        assert!(text.contains("feed=\"a\\\"b\""), "{text}");
    }
}
