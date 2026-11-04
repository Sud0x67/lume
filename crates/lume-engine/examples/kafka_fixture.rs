//! Deterministic broker fixtures used by scripts/kafka_acceptance.py.
use rdkafka::{
    ClientConfig, ClientContext, Message,
    producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext},
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

struct DeliveryCheck(Arc<AtomicBool>, Arc<Mutex<Vec<(i32, i64, i64)>>>);
impl ClientContext for DeliveryCheck {}
impl ProducerContext for DeliveryCheck {
    type DeliveryOpaque = ();
    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        match result {
            Err((error, _)) => {
                eprintln!("fixture delivery failed: {error}");
                self.0.store(true, Ordering::Relaxed);
            }
            Ok(m) => {
                let id = std::str::from_utf8(m.key().unwrap())
                    .unwrap()
                    .parse()
                    .unwrap();
                self.1.lock().unwrap().push((m.partition(), m.offset(), id));
            }
        }
    }
}
fn main() {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    assert!(
        args.len() >= 5,
        "brokers topic partitions start rows [normal|commit|abort] [fixed-partition]"
    );
    let partitions: i32 = args[2].parse().unwrap();
    let start: i64 = args[3].parse().unwrap();
    let rows: i64 = args[4].parse().unwrap();
    let transaction = args
        .get(5)
        .map(String::as_str)
        .filter(|mode| *mode != "normal");
    let fixed_partition = args
        .get(6)
        .filter(|p| p.as_str() != "all")
        .map(|p| p.parse::<i32>().unwrap());
    assert!(partitions > 0 && rows >= 0);
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &args[0])
        .set("message.timeout.ms", "10000")
        .set("enable.idempotence", "true");
    if transaction.is_some() {
        config.set(
            "transactional.id",
            format!("lume-fixture-{}-{}", args[1], std::process::id()),
        );
    }
    let failed = Arc::new(AtomicBool::new(false));
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let producer: BaseProducer<DeliveryCheck> = config
        .create_with_context(DeliveryCheck(failed.clone(), delivered.clone()))
        .unwrap();
    if transaction.is_some() {
        producer.init_transactions(Duration::from_secs(15)).unwrap();
        producer.begin_transaction().unwrap();
    }
    for n in 0..rows {
        let id = start + n;
        let payload = format!(
            "{{\"id\":{id},\"amount\":\"0.10\",\"ts\":\"2025-01-01 00:00:{:02}.000\"}}",
            id.rem_euclid(60)
        );
        producer
            .send(
                BaseRecord::to(&args[1])
                    .partition(fixed_partition.unwrap_or((n % partitions as i64) as i32))
                    .key(&id.to_string())
                    .payload(&payload),
            )
            .unwrap();
        producer.poll(Duration::ZERO);
    }
    producer.flush(Duration::from_secs(15)).unwrap();
    assert!(!failed.load(Ordering::Relaxed), "fixture delivery failed");
    match transaction {
        Some("commit") => producer
            .commit_transaction(Duration::from_secs(15))
            .unwrap(),
        Some("abort") => producer.abort_transaction(Duration::from_secs(15)).unwrap(),
        None => {}
        Some(mode) => panic!("unknown transaction fixture mode: {mode}"),
    }
    if let Some(path) = args.get(7) {
        let mut records = delivered.lock().unwrap().clone();
        records.sort();
        let records=records.into_iter().map(|(partition,offset,id)|serde_json::json!({"partition":partition,"offset":offset,"id":id,"visible":transaction!=Some("abort")})).collect::<Vec<_>>();
        std::fs::write(path,serde_json::to_vec_pretty(&serde_json::json!({"topic":args[1],"mode":transaction.unwrap_or("normal"),"records":records})).unwrap()).unwrap();
    }
    println!("produced {rows} records into {} partitions", partitions);
}
