//! Needs PostgreSQL: `docker compose up -d --wait postgres`. Another address goes into `BATCHWRIGHT_PG`. The collector is in here.

use axum::{Router, body::Bytes, extract::State, routing::post};
use kit::{Db, new_name, run, signal};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value};
use opentelemetry_proto::tonic::metrics::v1::{metric, number_data_point};
use opentelemetry_proto::tonic::trace::v1::Span;
use prost::Message;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::process::Command;

const ALL: i64 = 100_000;

/// What has arrived: the sums of the numbers by name and attributes, and the spans.
#[derive(Default)]
struct Got {
    numbers: BTreeMap<String, f64>,
    spans: Vec<Span>,
}

type Collector = Arc<Mutex<Got>>;

/// Those attributes that are texts.
fn texts(attributes: &[KeyValue]) -> BTreeMap<&str, &str> {
    let texts = attributes
        .iter()
        .filter_map(|it| match it.value.as_ref()?.value.as_ref()? {
            any_value::Value::StringValue(text) => Some((&*it.key, &**text)),
            _ => None,
        });
    texts.collect()
}

async fn metrics(State(got): State<Collector>, body: Bytes) {
    let all = ExportMetricsServiceRequest::decode(body).unwrap();
    let scopes = all.resource_metrics.iter().flat_map(|it| &it.scope_metrics);
    for one in scopes.flat_map(|it| &it.metrics) {
        let Some(metric::Data::Sum(sum)) = &one.data else {
            panic!("{one:?}");
        };
        // So they can be added up.
        assert_eq!(
            sum.aggregation_temporality().as_str_name(),
            "AGGREGATION_TEMPORALITY_DELTA"
        );
        for point in &sum.data_points {
            let name = format!("{} {:?}", one.name, texts(&point.attributes));
            let value = match point.value.unwrap() {
                number_data_point::Value::AsInt(value) => value as f64,
                number_data_point::Value::AsDouble(value) => value,
            };
            *got.lock().unwrap().numbers.entry(name).or_default() += value;
        }
    }
}

async fn traces(State(got): State<Collector>, body: Bytes) {
    let all = ExportTraceServiceRequest::decode(body).unwrap();
    let scopes = all.resource_spans.into_iter().flat_map(|it| it.scope_spans);
    got.lock()
        .unwrap()
        .spans
        .extend(scopes.flat_map(|it| it.spans));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_collector_gets_the_numbers_and_the_spans() {
    let got = Collector::default();
    let collector = Router::new()
        .route("/v1/metrics", post(metrics))
        .route("/v1/traces", post(traces));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let collector = axum::serve(listener, collector.with_state(Arc::clone(&got)));
    tokio::spawn(async move { collector.await.unwrap() });

    let db = Db::new(include_str!("../tables.sql")).await;
    let mut orders = "id,customer,amount\n".to_string();
    for id in 0..ALL {
        let amount = if id == 7 { "a lot" } else { "7" };
        writeln!(orders, "{id},C{},{amount}", id % 99).unwrap();
    }
    let file = std::env::temp_dir().join(new_name("orders"));
    std::fs::write(&file, orders).unwrap();
    let load = |file: &str, key: &str| {
        let mut program = Command::new(env!("CARGO_BIN_EXE_watch-opentelemetry"));
        program.args([file, key]).env("DATABASE_URL", &db.url);
        program.env("OTEL_EXPORTER_OTLP_ENDPOINT", &address);
        program
    };
    let path = file.to_str().unwrap();
    let there = async || db.number("select count(*) from orders").await;
    signal("KILL", &mut load(path, "1"), async || there().await > 0).await;
    let before = there().await;
    assert!(before < ALL - 1, "that was too late");
    run(&mut load(path, "1")).await.with(0);
    assert_eq!(there().await, ALL - 1);
    run(&mut load("no such file", "2")).await.with(1);

    let got = std::mem::take(&mut *got.lock().unwrap());
    let number = |name: &str| got.numbers.get(name).copied();
    // This is what the second start has done. The first one has not come to say anything.
    let written = r#"batch.items {"batch.became": "written", "batch.job": "load-orders", "batch.step": "load"}"#;
    assert_eq!(
        number(written),
        Some((ALL - 1 - before) as f64),
        "{:#?}",
        got.numbers
    );
    for ending in ["completed", "failed"] {
        let name =
            format!(r#"batch.starts {{"batch.ending": "{ending}", "batch.job": "load-orders"}}"#);
        assert_eq!(number(&name), Some(1.0), "{:#?}", got.numbers);
    }
    let span = |name: &str, key: &str| {
        let mut spans = got.spans.iter().filter(|span| span.name == name);
        spans.find(|span| texts(&span.attributes).get("key") == Some(&key))
    };
    let (good, bad) = (span("job", "1").unwrap(), span("job", "2").unwrap());
    assert_eq!(good.status.as_ref().map_or(0, |status| status.code), 0);
    assert_eq!(bad.status.as_ref().unwrap().code, 2, "{bad:#?}");
    let inside = got
        .spans
        .iter()
        .filter(|span| span.parent_span_id == good.span_id);
    let inside: Vec<_> = inside
        .map(|span| (&*span.name, texts(&span.attributes)["step"]))
        .collect();
    assert_eq!(inside, [("part", "load")]);
    std::fs::remove_file(file).unwrap();
    db.remove().await;
}
