//! Kafka consumer + Resonate worker.
//!
//! This binary does three things:
//! 1. Registers the workflow + leaf functions with Resonate so this
//!    process can both *dispatch* and *execute* workflows.
//! 2. Subscribes to the `records_to_be_deleted` topic.
//! 3. For every Kafka message, calls `resonate.run(...).spawn()` —
//!    the Rust SDK's non-blocking dispatch (the equivalent of TS
//!    `beginRun`). The consumer never blocks on workflow completion;
//!    each record id becomes a Resonate promise id, so duplicates dedupe.

use example_kafka_worker_rs::{
    delete_batch, enqueue_completion, workflow, BOOTSTRAP_SERVERS, CONSUMER_GROUP_ID,
    TOPIC_TO_DELETE,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use resonate::prelude::*;

#[tokio::main]
async fn main() {
    let resonate = Resonate::new(ResonateConfig {
        url: Some("http://localhost:8001".into()),
        group: Some("workers".into()),
        ..Default::default()
    });

    // Registering here means this process can execute workflows that get
    // dispatched to the `workers` group — including the ones it dispatches
    // itself in the loop below.
    resonate.register(workflow).unwrap();
    resonate.register(delete_batch).unwrap();
    resonate.register(enqueue_completion).unwrap();

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", CONSUMER_GROUP_ID)
        .set("bootstrap.servers", BOOTSTRAP_SERVERS)
        .set("enable.auto.commit", "true")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("failed to create kafka consumer");

    consumer
        .subscribe(&[TOPIC_TO_DELETE])
        .expect("failed to subscribe to topic");

    println!("processor running");

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("shutting down consumer.");
                break;
            }
            msg = consumer.recv() => {
                match msg {
                    Err(e) => eprintln!("kafka error: {e}"),
                    Ok(m) => {
                        let payload = match m.payload_view::<str>() {
                            Some(Ok(s)) => s.to_string(),
                            Some(Err(e)) => {
                                eprintln!("failed to decode message as utf8: {e}");
                                continue;
                            }
                            None => continue,
                        };

                        // Tolerate either a bare JSON string or a
                        // `[record_id, ...]` array — matches the producer
                        // and the TS variant.
                        let record_id: Option<String> = match serde_json::from_str::<serde_json::Value>(&payload) {
                            Ok(serde_json::Value::String(s)) => Some(s),
                            Ok(serde_json::Value::Array(arr)) => arr
                                .into_iter()
                                .next()
                                .and_then(|v| v.as_str().map(|s| s.to_string())),
                            _ => None,
                        };
                        let record_id = match record_id {
                            Some(s) => s,
                            None => {
                                eprintln!("unexpected message shape on {}: {payload}", m.topic());
                                continue;
                            }
                        };

                        let partition = m.partition();
                        let offset = m.offset().to_string();

                        // Non-blocking dispatch — the Rust SDK equivalent
                        // of TS `beginRun`. We get a handle back and drop
                        // it; the workflow runs in the background, on this
                        // worker or any other in the `workers` group.
                        match resonate
                            .run(&record_id, workflow, (record_id.clone(), offset.clone()))
                            .target("poll://any@workers")
                            .spawn()
                            .await
                        {
                            Ok(_handle) => {
                                println!(
                                    "kicked off workflow for record {record_id} (partition={partition}, offset={offset})"
                                );
                            }
                            Err(e) => eprintln!("failed to begin workflow for {record_id}: {e}"),
                        }
                    }
                }
            }
        }
    }

    resonate.stop().await.ok();
}
