//! What a job tells OpenTelemetry: numbers of its own, and the spans of the engine.
//!
//! Both go to a collector with OTLP over HTTP. Its address and all else comes from the usual variables, such as
//! `OTEL_EXPORTER_OTLP_ENDPOINT`. Unless that is set it is `http://localhost:4318`.
//!
//! # What an alarm looks at
//!
//! At `batch.starts` with `batch.ending = completed`: if there was none in the last 26 hours, a job that runs every night has failed, hangs
//! or was never started. Nobody keeps the last value of a number once the program is gone, as a Pushgateway does for Prometheus. So
//! an alarm that only compares a value is silent when nothing comes, and that is what it is for. In PromQL:
//! `absent_over_time(batch_starts_total{batch_job="load-orders", batch_ending="completed"}[26h])`.
//!
//! # Spans
//!
//! Each start is a span `job` with the key of the run, and each part of a step a span `part` inside of it. What the engine logs becomes an event of
//! its span. A span is sent when it ends. So of a process that was killed there are the parts that were done, without the `job` around them.

use batchwright::{Progress, Result};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, MeterProvider};
use opentelemetry::trace::TracerProvider;
use opentelemetry_otlp::{MetricExporter, SpanExporter};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{SdkMeterProvider, Temporality};
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// The way to the collector.
pub struct Telemetry {
    meters: SdkMeterProvider,
    tracers: SdkTracerProvider,
}

impl Telemetry {
    pub fn start(service: &'static str) -> Result<Self> {
        let about = Resource::builder().with_service_name(service).build();
        // Each start tells what it has done itself, and the sum over all of them is what was done. With sums that grow, which is the usual
        // way, every start would need a name of its own, and would be a time series of its own.
        let exporter = MetricExporter::builder()
            .with_http()
            .with_temporality(Temporality::Delta);
        let meters = SdkMeterProvider::builder().with_periodic_exporter(exporter.build()?);
        let meters = meters.with_resource(about.clone()).build();
        let exporter = SpanExporter::builder().with_http().build()?;
        let tracers = SdkTracerProvider::builder().with_batch_exporter(exporter);
        let tracers = tracers.with_resource(about).build();
        let spans = tracing_opentelemetry::layer().with_tracer(tracers.tracer("batchwright"));
        let log = tracing_subscriber::fmt::layer();
        tracing_subscriber::registry()
            .with(LevelFilter::INFO)
            .with(log)
            .with(spans)
            .init();
        Ok(Telemetry { meters, tracers })
    }

    pub fn numbers(&self) -> Numbers {
        let meter = self.meters.meter("batchwright");
        Numbers {
            items: meter.u64_counter("batch.items").with_unit("{item}").build(),
            time: meter.f64_counter("batch.time").with_unit("s").build(),
            tries: meter.u64_counter("batch.tries").with_unit("{try}").build(),
            starts: meter
                .u64_counter("batch.starts")
                .with_unit("{start}")
                .build(),
        }
    }

    /// Sends what is left and waits for it. Otherwise the last of it gets lost, and of a short job that is all.
    pub fn end(self) {
        for ended in [self.meters.shutdown(), self.tracers.shutdown()] {
            if let Err(error) = ended {
                eprintln!("the collector does not have all of it: {error}");
            }
        }
    }
}

/// The numbers of a job.
pub struct Numbers {
    items: Counter<u64>,
    time: Counter<f64>,
    tries: Counter<u64>,
    starts: Counter<u64>,
}

impl Numbers {
    /// For `Job::watch`. The key of the run is no attribute here, because each value of one makes another time series. It is in the spans.
    pub fn add(&self, new: &Progress) {
        let job = KeyValue::new("batch.job", new.job.clone());
        let Some(step) = &new.step else {
            if let Some(ending) = new.ending {
                self.starts
                    .add(1, &[job, KeyValue::new("batch.ending", ending)]);
            }
            return;
        };
        let step = KeyValue::new("batch.step", without_parts(step));
        for (became, items) in [
            ("read", new.counts.read),
            ("written", new.counts.written),
            ("rejected", new.counts.rejected),
            ("in_doubt", new.counts.in_doubt),
        ] {
            let became = KeyValue::new("batch.became", became);
            self.items.add(items, &[job.clone(), step.clone(), became]);
        }
        for (went_to, time) in [
            ("reading", new.times.read),
            ("working", new.times.work),
            ("writing", new.times.write),
            ("saving", new.times.save),
            ("waiting", new.times.wait),
        ] {
            let went_to = KeyValue::new("batch.went_to", went_to);
            self.time
                .add(time.as_secs_f64(), &[job.clone(), step.clone(), went_to]);
        }
        self.tries.add(new.times.tries, &[job, step]);
    }
}

/// `files[3] > load` is the same step in all parts.
fn without_parts(step: &str) -> String {
    let (around, name) = step.rsplit_once(" > ").unwrap_or(("", step));
    let around = around.split(" > ").filter(|step| !step.is_empty());
    let around = around.map(|step| step.rsplit_once('[').map_or(step, |(step, _)| step));
    around.chain([name]).collect::<Vec<_>>().join(" > ")
}
