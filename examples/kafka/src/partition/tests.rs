use super::*;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{FutureProducer, FutureRecord};
use tokio::time::sleep;

/// The client brings these two brokers along for tests. The one that it reads from has 60 of 100 messages at first.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_that_is_behind_does_not_end_the_source() {
    let (cluster, topic) = (MockCluster::new(2).unwrap(), "orders");
    cluster.create_topic(topic, 1, 2).unwrap();
    cluster.partition_leader(topic, 0, Some(1)).unwrap();
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", cluster.bootstrap_servers());
    let producer: FutureProducer = config.create().unwrap();
    for number in 0..100 {
        let text = number.to_string();
        let message = FutureRecord::<str, str>::to(topic).payload(&text);
        producer.send(message, ANSWER).await.unwrap();
    }
    cluster.partition_follower(topic, 0, 2).unwrap();
    let has = |end| cluster.follower_watermarks(topic, 0, None, end).unwrap();
    has(Some(60));

    let mut kafka = Kafka::new(config).unwrap();
    // Whoever reads only what is committed gets the end of the leader from these brokers, and real ones say where their own is.
    kafka.config.set("isolation.level", "read_uncommitted");
    let range = Range {
        topic: topic.into(),
        topic_id: String::new(),
        partition: 0,
        from: 0,
        to: 100,
    };
    let mut reader = kafka.messages(range).open(None).await.unwrap();
    let read = async {
        let mut read = vec![];
        while let Some((_, offset)) = reader.next().await.unwrap() {
            read.push(offset);
        }
        read
    };
    let catch_up = async {
        sleep(Duration::from_secs(1)).await;
        has(None);
    };
    let (read, ()) = tokio::join!(read, catch_up);
    assert_eq!(read, Vec::from_iter(0..100));
}
