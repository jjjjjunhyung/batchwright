# Examples

Programs that use batchwright together with something else. Each begins with what it shows and why it is built like that, and is short enough
to be copied. Each has a test that kills it in the middle, starts it again and counts what is there then. Those of `export` and `cronjob` also
let it die at every other moment, with the module `testing` of the crate.

| | |
|---|---|
| [`kafka`](kafka/src/main.rs) | loads a topic of Kafka into PostgreSQL, each message once. Its [source](kafka/src/partition.rs) reads a partition from one offset to another |
| [`queue`](queue/src/bin/work.rs) | works on the messages of a RabbitMQ queue, which a [receiver](queue/src/bin/receive.rs) puts into a table before |
| [`xml`](xml/src/main.rs) | loads a large XML file. Its [source](xml/src/elements.rs) goes on in the middle of it |
| [`avro`](avro/src/main.rs) | loads an Avro object container file. Its [source](avro/src/objects.rs) goes on at a block |
| [`export`](export/src/main.rs) | writes a table into one packed file, several pieces at the same time, and [sends it away](export/src/export.rs) once |
| [`prometheus`](prometheus/src/main.rs) | tells Prometheus [what a job does](prometheus/src/numbers.rs), with the [alarms](prometheus/alerts.yml) for it |
| [`opentelemetry`](opentelemetry/src/main.rs) | tells OpenTelemetry [the same](opentelemetry/src/telemetry.rs), with the spans of the engine |
| [`cronjob`](cronjob/src/main.rs) | a nightly job as a team would write it: [files, a database and a service](cronjob/src/settle.rs), and [Kubernetes](cronjob/k8s/cronjob.yaml) |

## Try one

The servers come with [compose.yml](compose.yml), and each example says which of them it needs:

```sh
cd examples
docker compose up -d --wait postgres kafka
cargo run -p kafka-partitions --bin fill -- orders 1000000
cargo run -p kafka-partitions -- orders 2027-01-02
```

Press Ctrl-C while it works, and start it again with the same key: it goes on at once. After a `kill -9` the next start waits for up to 30
seconds first, because the other process could still be at work.

## Test them

```sh
docker compose up -d --wait postgres kafka rabbitmq pushgateway
cargo test
cronjob/k8s/try.sh     # the CronJob in a Kubernetes of its own, in a container
```

If your servers are somewhere else, their addresses go into `BATCHWRIGHT_PG`, `KAFKA`, `AMQP` and `PUSHGATEWAY`. The programs themselves take
the one of their database from `DATABASE_URL`.

## Copy one

This is a workspace of its own, so that what the examples need is never a dependency of the crate. They take the crate from this
repository. Your program takes it from crates.io:

```toml
batchwright = { version = "1", features = ["postgres"] }
```

All of them keep their runs in PostgreSQL. With another database a job looks the same, and only the statements in its functions are others. The
crate itself has one example [for MySQL and MariaDB](../crates/batchwright/examples/import_mysql.rs) and one
[for MongoDB](../crates/batchwright/examples/import_mongodb.rs).

The examples are checked every week with the newest versions of everything that goes together with these:

| | | |
|---|---|---|
| `kafka` | rdkafka 0.40 | Kafka 4.4 |
| `queue` | lapin 4.13 | RabbitMQ 4.4 |
| `xml` | quick-xml 0.43 | |
| `avro` | apache-avro 0.23 | |
| `export` | flate2 1.1, reqwest 0.13 | |
| `prometheus` | prometheus 0.14, reqwest 0.13 | Pushgateway 1.11, Prometheus 3.17 |
| `opentelemetry` | opentelemetry 0.33, tracing-opentelemetry 0.34 | Collector 0.167 |
| `cronjob` | reqwest 0.13 | Kubernetes 1.37 |
