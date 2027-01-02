//! The id of a topic. One that is deleted and made anew under the same name gets another one.
//!
//! librdkafka knows it, but rdkafka 0.40 does not show it. So this asks the C library itself, and is the only `unsafe` code here.

use crate::partition::Client;
use batchwright::{Result, passing};
use rdkafka::bindings::*;
use rdkafka::consumer::Consumer;
use rdkafka::types::RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR as NO_ERROR;
use std::ffi::{CStr, CString};
use std::ptr::null;
use std::time::Duration;

/// Waits for the answer, and holds the thread meanwhile.
#[allow(unsafe_code)]
pub fn topic_id(client: &Client, topic: &str, limit: Duration) -> Result<String> {
    let name = CString::new(topic)?;
    let mut names = [name.as_ptr()];
    // SAFETY: the client and the name are there until the end of this function. All texts are copied before the answer that they belong to
    // is destroyed, and each thing that is made here is destroyed once.
    unsafe {
        let text = |text| CStr::from_ptr(text).to_string_lossy().into_owned();
        let client = client.client().native_ptr();
        let queue = rd_kafka_queue_new(client);
        let topics = rd_kafka_TopicCollection_of_topic_names(names.as_mut_ptr(), 1);
        rd_kafka_DescribeTopics(client, topics, null(), queue);
        let answer = rd_kafka_queue_poll(queue, limit.as_millis() as i32);
        let id = if answer.is_null() {
            Err(passing(format!(
                "the brokers did not say which topic {topic} is"
            )))
        } else if rd_kafka_event_error(answer) != NO_ERROR {
            Err(passing(text(rd_kafka_event_error_string(answer))))
        } else {
            let mut count = 0;
            let result = rd_kafka_event_DescribeTopics_result(answer);
            // One was asked for, so there is one.
            let about = *rd_kafka_DescribeTopics_result_topics(result, &mut count);
            let error = rd_kafka_TopicDescription_error(about);
            if rd_kafka_error_code(error) == NO_ERROR {
                Ok(text(rd_kafka_Uuid_base64str(
                    rd_kafka_TopicDescription_topic_id(about),
                )))
            } else {
                Err(format!("the topic {topic}: {}", text(rd_kafka_error_string(error))).into())
            }
        };
        rd_kafka_event_destroy(answer);
        rd_kafka_TopicCollection_destroy(topics);
        rd_kafka_queue_destroy(queue);
        id
    }
}
