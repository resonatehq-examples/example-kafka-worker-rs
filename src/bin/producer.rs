//! Test producer — drops N JSON-encoded record ids onto the
//! `records_to_be_deleted` topic. Run with:
//!
//!     cargo run --bin producer -- -n 25
//!
//! Each id becomes the durable promise id when the consumer dispatches
//! the workflow, so re-running the producer with the same ids is a
//! safe no-op (Resonate dedupes on promise id).

use example_kafka_worker_rs::{BOOTSTRAP_SERVERS, TOPIC_TO_DELETE};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;
use uuid::Uuid;

fn parse_count() -> usize {
    let args: Vec<String> = std::env::args().collect();
    let flag_idx = args.iter().position(|a| a == "-n" || a == "--number");
    let Some(idx) = flag_idx else {
        eprintln!("Usage: cargo run --bin producer -- -n <count>");
        std::process::exit(1);
    };
    let raw = args.get(idx + 1).map(|s| s.as_str()).unwrap_or("");
    match raw.parse::<usize>() {
        Ok(n) if n >= 1 => n,
        _ => {
            eprintln!("`-n` must be a positive integer");
            std::process::exit(1);
        }
    }
}

#[tokio::main]
async fn main() {
    let n = parse_count();

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", BOOTSTRAP_SERVERS)
        .set("message.timeout.ms", "5000")
        .create()
        .expect("failed to create kafka producer");

    for _ in 0..n {
        // Strip dashes so the id matches the TS variant's encoding.
        let id = Uuid::new_v4().simple().to_string();
        let payload = serde_json::to_string(&id).expect("encode id");

        let delivery = producer
            .send(
                FutureRecord::<(), String>::to(TOPIC_TO_DELETE).payload(&payload),
                Duration::from_secs(5),
            )
            .await;

        match delivery {
            Ok((partition, offset)) => println!(
                "Record produced to {TOPIC_TO_DELETE} [{partition}] at offset {offset}"
            ),
            Err((e, _)) => eprintln!("kafka send failed: {e}"),
        }
    }

    println!("Produced {n} messages.");
}
