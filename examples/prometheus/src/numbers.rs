//! What a job tells Prometheus.
//!
//! Prometheus asks the programs that are there, and a job is gone when it asks. So the numbers stay somewhere else:
//!
//! - **In a file**, if the job always runs on the same machine, with cron or systemd. The node_exporter of this machine shows what is in the
//!   files `*.prom` of a folder (`--collector.textfile.directory`). Nothing else has to run, and nothing can be away.
//! - **In a Pushgateway**, if each start can be on another machine, as in Kubernetes. A file would stay where the last start has
//!   left it, and go on to say that all is well. Without `--persistence.file` it forgets everything when it is started again, and then the
//!   alarm below rings until the next start of the job.
//!
//! # What an alarm looks at
//!
//! At `batch_last_completed_timestamp_seconds`: if it is too old the job has failed, hangs or was never started. So one alarm finds all of
//! these. It is in `alerts.yml`, with the one for items that were left out. Not at how the counters grow. Of a job that takes a minute
//! Prometheus sees one value or two, and `rate` and `increase` make nothing of the first one.
//!
//! # Labels
//!
//! Each value of a label makes another time series, which Prometheus keeps for weeks. So there is the name of the job and that of the
//! step, and never the key of the run, the number of a part or the name of a pod.

use batchwright::store::{RunQuery, Store};
use batchwright::{Progress, Result};
use prometheus::{CounterVec, GaugeVec, IntCounterVec, Opts, Registry, TextEncoder};
use std::env::var;
use std::time::{Duration, UNIX_EPOCH};

pub struct Numbers {
    /// The name of the job. The label is not called `job`, because Prometheus writes its own name for what it has asked there.
    batch: String,
    registry: Registry,
    items: IntCounterVec,
    seconds: CounterVec,
    tries: IntCounterVec,
    completed_at: GaugeVec,
    completed_items: GaugeVec,
}

impl Numbers {
    pub fn new(batch: &str) -> Result<Self> {
        let registry = Registry::new();
        let text = |name, what: &str| Opts::new(name, what);
        let items = text("batch_items_total", "Items, by what has become of them");
        let items = IntCounterVec::new(items, &["batch", "step", "became"])?;
        let seconds = text(
            "batch_seconds_total",
            "Where the time went, added up over the parts of a step",
        );
        let seconds = CounterVec::new(seconds, &["batch", "step", "went_to"])?;
        let tries = text("batch_tries_total", "How often something was tried again");
        let tries = IntCounterVec::new(tries, &["batch", "step"])?;
        let completed_at = text(
            "batch_last_completed_timestamp_seconds",
            "When a run was completed last",
        );
        let completed_at = GaugeVec::new(completed_at, &["batch"])?;
        let completed_items = text(
            "batch_last_completed_items",
            "What has become of the items of that run",
        );
        let completed_items = GaugeVec::new(completed_items, &["batch", "became"])?;
        registry.register(Box::new(items.clone()))?;
        registry.register(Box::new(seconds.clone()))?;
        registry.register(Box::new(tries.clone()))?;
        registry.register(Box::new(completed_at.clone()))?;
        registry.register(Box::new(completed_items.clone()))?;
        Ok(Numbers {
            batch: batch.into(),
            registry,
            items,
            seconds,
            tries,
            completed_at,
            completed_items,
        })
    }

    /// For `Job::watch`. The job waits for it, so it only adds up what is new.
    pub fn add(&self, new: &Progress) {
        let Some(step) = &new.step else {
            return;
        };
        let (batch, step) = (&*self.batch, &*without_parts(step));
        let counts = &new.counts;
        for (became, items) in [
            ("read", counts.read),
            ("written", counts.written),
            ("rejected", counts.rejected),
            ("in_doubt", counts.in_doubt),
        ] {
            self.items
                .with_label_values(&[batch, step, became])
                .inc_by(items);
        }
        let times = &new.times;
        for (went_to, time) in [
            ("reading", times.read),
            ("working", times.work),
            ("writing", times.write),
            ("saving", times.save),
            ("waiting", times.wait),
        ] {
            self.seconds
                .with_label_values(&[batch, step, went_to])
                .inc_by(time.as_secs_f64());
        }
        self.tries
            .with_label_values(&[batch, step])
            .inc_by(times.tries);
    }

    /// Takes note of the run that was completed last. The database knows it best: this start can have failed, and it still has to say when
    /// the last good one was.
    pub async fn look(&self, store: &impl Store) -> Result<()> {
        let completed = RunQuery::new()
            .job(&*self.batch)
            .completed_within(Duration::MAX);
        let runs = store.runs(&completed).await?;
        // One that began before the others can have been completed after them.
        let Some(last) = runs.iter().max_by_key(|run| run.ended_at) else {
            return Ok(());
        };
        let at = last
            .ended_at
            .ok_or("a completed run has an end")?
            .duration_since(UNIX_EPOCH)?;
        self.completed_at
            .with_label_values(&[&self.batch])
            .set(at.as_secs_f64());
        let counts = &last.counts;
        for (became, items) in [
            ("read", counts.read),
            ("written", counts.written),
            ("rejected", counts.rejected),
            ("in_doubt", counts.in_doubt),
        ] {
            self.completed_items
                .with_label_values(&[&*self.batch, became])
                .set(items as f64);
        }
        Ok(())
    }

    /// Puts all of it where Prometheus finds it.
    pub async fn publish(&self) -> Result<()> {
        let text = TextEncoder::new().encode_to_string(&self.registry.gather())?;
        if let Ok(file) = var("METRICS_FILE") {
            // Under another name first, so that nobody reads half of it.
            let draft = format!("{file}.new");
            std::fs::write(&draft, &text)?;
            std::fs::rename(&draft, &file)?;
        }
        if let Ok(gateway) = var("PUSHGATEWAY") {
            // This takes the place of all that the job has pushed before. If several processes share a run, each needs a group of its own,
            // such as `/process/0`. Not with the name of a pod: the Pushgateway keeps every group until somebody deletes it.
            let address = format!("{gateway}/metrics/job/{}", self.batch);
            let push = reqwest::Client::new().put(address).body(text);
            push.timeout(Duration::from_secs(5))
                .send()
                .await?
                .error_for_status()?;
        }
        Ok(())
    }
}

/// `files[3] > load` is the same step in all parts.
fn without_parts(step: &str) -> String {
    let (around, name) = step.rsplit_once(" > ").unwrap_or(("", step));
    let around = around.split(" > ").filter(|step| !step.is_empty());
    let around = around.map(|step| step.rsplit_once('[').map_or(step, |(step, _)| step));
    around.chain([name]).collect::<Vec<_>>().join(" > ")
}

#[test]
fn a_step_inside_of_a_part_has_the_same_name_in_all_of_them() {
    for (step, label) in [
        ("load", "load"),
        ("files[old]", "files[old]"),
        ("files[3] > load", "files > load"),
        (
            "files[old][3] > days[12] > load",
            "files[old] > days > load",
        ),
    ] {
        assert_eq!(without_parts(step), label);
    }
}
