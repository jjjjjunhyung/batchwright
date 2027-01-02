//! Sends some payments to a queue, each with an id of its own: `cargo run -p queue-inbox --bin send -- payments 10000`.
//!
//! The id belongs to the payment and not to the call. So a sender that has not heard whether one has arrived sends it once more with the same
//! id, and it counts once.

use lapin::options::{BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions};
use lapin::types::FieldTable;
use lapin::{BasicProperties, Connection, ConnectionProperties};
use std::env::var;
use std::time::{SystemTime, UNIX_EPOCH};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    let [_, queue, number] = &args[..] else {
        return Err("usage: send <queue> <number>".into());
    };
    let broker = var("AMQP").unwrap_or("amqp://guest:guest@127.0.0.1:5672/%2f".into());
    let connection = Connection::connect(&broker, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    let durable = QueueDeclareOptions::durable();
    channel
        .queue_declare(queue.as_str().into(), durable, FieldTable::default())
        .await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;

    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let mut sent = vec![];
    for number in 0..number.parse()? {
        // It is there after the broker was started again.
        let about = BasicProperties::default().with_delivery_mode(2);
        let about = about.with_message_id(format!("{now}-{number}").into());
        let (account, amount) = (number % 9, number % 100);
        let text = format!(r#"{{ "account": "A{account}", "amount": {amount} }}"#);
        let options = BasicPublishOptions::default();
        let queue = queue.as_str().into();
        let message = channel.basic_publish("".into(), queue, options, text.as_bytes(), about);
        sent.push(message.await?);
    }
    // The broker says of each message whether it has it. If one is missing, all of them can be sent once more.
    for sent in sent {
        if !sent.await?.is_ack() {
            return Err("the broker does not have all of them".into());
        }
    }
    Ok(())
}
