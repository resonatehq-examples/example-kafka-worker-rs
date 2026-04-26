// `Result` and `Error` in the function signatures below resolve to the
// `resonate::prelude::*` re-exports once the `#[resonate::function]` macro
// expands them.
#[allow(unused_imports)]
use resonate::prelude::*;

use rand::Rng;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;

pub const BOOTSTRAP_SERVERS: &str = "localhost:9092";
pub const TOPIC_TO_DELETE: &str = "records_to_be_deleted";
pub const TOPIC_DELETED: &str = "records_that_were_deleted";
pub const CONSUMER_GROUP_ID: &str = "record_consumer_group";

/// Step 1: simulate deleting a batch of rows for a given record id.
///
/// Two random outcomes mirror the TS/Py variants:
/// - 25% chance of a transient error — Resonate retries automatically.
/// - 25% chance the deletion is "done" — returning false stops the loop.
#[resonate::function]
pub async fn delete_batch(record_id: String) -> Result<bool> {
    println!("deleting a batch of rows related to record {record_id}");
    let mut rng = rand::thread_rng();
    if rng.gen_range(0..100) < 25 {
        let msg = format!("simulated error while processing record {record_id}");
        println!("{msg}");
        return Err(Error::Application { message: msg });
    }
    if rng.gen_range(0..100) < 25 {
        return Ok(false);
    }
    Ok(true)
}

/// Step 2: publish a "completion" message to the deleted topic.
///
/// The payload is a JSON array of `[record_id, previous_offset]` so a
/// downstream consumer can compare the order rows arrived versus the
/// order rows finished processing.
#[resonate::function]
pub async fn enqueue_completion(record_id: String, previous_offset: String) -> Result<()> {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", BOOTSTRAP_SERVERS)
        .set("message.timeout.ms", "5000")
        .create()
        .map_err(|e| Error::Application {
            message: format!("kafka producer create failed: {e}"),
        })?;

    let payload = serde_json::to_string(&(record_id.clone(), previous_offset.clone()))?;

    producer
        .send(
            FutureRecord::<(), String>::to(TOPIC_DELETED).payload(&payload),
            Duration::from_secs(5),
        )
        .await
        .map_err(|(e, _)| Error::Application {
            message: format!("kafka send failed: {e}"),
        })?;

    Ok(())
}

/// The durable workflow.
///
/// Loops until `delete_batch` returns false, then publishes a completion
/// message. Each `ctx.run(...)` call is a checkpoint — if the worker
/// crashes mid-flight, Resonate replays from the last checkpoint and the
/// workflow resumes on whichever worker picks it up next.
#[resonate::function]
pub async fn workflow(ctx: &Context, record_id: String, offset: String) -> Result<String> {
    println!("processing record {record_id} in position {offset}");
    while ctx.run(delete_batch, record_id.clone()).await? {
        println!("record {record_id} still has rows to delete");
        ctx.sleep(Duration::from_secs(5)).await?;
    }
    println!("all rows deleted for record {record_id} in position {offset}");
    ctx.run(enqueue_completion, (record_id.clone(), offset.clone()))
        .await?;
    Ok(format!("workflow {record_id} completed"))
}
