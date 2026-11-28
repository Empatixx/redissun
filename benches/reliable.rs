//! What the Lua core of the reliable objects costs: a `ReliableQueue` add + poll + ack round trip, and a
//! `ReliablePubSubTopic` publish to 1 and to 10 subscriptions.
//!
//! ```bash
//! REDISSUN_BENCH_URL=redis://127.0.0.1:6379 cargo bench --bench reliable
//! ```
//!
//! Each case runs sequentially (latency) and with 16 tasks (throughput). The spec's threshold: if a publish to 10
//! subscriptions costs more than 3× a publish to one, the topic should move to Streams.

use redissun::{Client, JsonCodec, ReliablePubSubTopic, ReliableQueue};
use std::error::Error;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type BoxError = Box<dyn Error + Send + Sync>;
type Topic = ReliablePubSubTopic<String, JsonCodec>;

const WARMUP: Duration = Duration::from_secs(1);
const MEASURE: Duration = Duration::from_secs(3);
const TASKS: usize = 16;

fn run_id() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default()
}

/// Runs `op` for [`WARMUP`] and then for [`MEASURE`] on one task, returning the median and p99 latency.
async fn latency<F, Fut>(op: F) -> Result<(f64, f64), BoxError>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<(), BoxError>>,
{
    let end = Instant::now() + WARMUP;
    while Instant::now() < end {
        op().await?;
    }
    let mut samples = Vec::new();
    let end = Instant::now() + MEASURE;
    while Instant::now() < end {
        let started = Instant::now();
        op().await?;
        samples.push(started.elapsed());
    }
    samples.sort();
    let at = |q: f64| {
        samples
            .get(((samples.len().saturating_sub(1)) as f64 * q) as usize)
            .map_or(0.0, |d| d.as_secs_f64() * 1e6)
    };
    Ok((at(0.5), at(0.99)))
}

/// Runs `op` on [`TASKS`] tasks for [`MEASURE`] and returns the operations per second.
async fn throughput<F, Fut>(op: F) -> Result<f64, BoxError>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
{
    let op = Arc::new(op);
    let done = Arc::new(AtomicU64::new(0));
    let end = Instant::now() + MEASURE;
    let mut tasks = Vec::new();
    for _ in 0..TASKS {
        let (op, done) = (op.clone(), done.clone());
        tasks.push(tokio::spawn(async move {
            while Instant::now() < end {
                op().await?;
                done.fetch_add(1, Ordering::Relaxed);
            }
            Ok::<_, BoxError>(())
        }));
    }
    let started = Instant::now();
    for task in tasks {
        task.await??;
    }
    Ok(done.load(Ordering::Relaxed) as f64 / started.elapsed().as_secs_f64())
}

async fn queue_round(queue: ReliableQueue<String, JsonCodec>) -> Result<(), BoxError> {
    queue.add("payload").await?;
    if let Some(delivery) = queue.poll().await? {
        delivery.ack().await?;
    }
    Ok(())
}

async fn topic_with(client: &Client, run: u128, subscriptions: usize) -> Result<Topic, BoxError> {
    let topic: Topic =
        client.reliable_pubsub_topic(format!("bench:reliable:{run}:t{subscriptions}"));
    for i in 0..subscriptions {
        topic.create_subscription().name(format!("s{i}")).await?;
    }
    Ok(topic)
}

fn report(case: &str, (p50, p99): (f64, f64), per_second: f64) {
    println!("{case:<28} p50 {p50:>8.1} µs   p99 {p99:>8.1} µs   {per_second:>9.0} ops/s ({TASKS} tasks)");
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), BoxError> {
    let url =
        std::env::var("REDISSUN_BENCH_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into());
    let client = Client::builder().url(url).build().await?;
    let run = run_id();

    let queue: ReliableQueue<String, JsonCodec> =
        client.reliable_queue(format!("bench:reliable:{run}:q"));
    let q = queue.clone();
    let lat = latency(|| queue_round(q.clone())).await?;
    let q = queue.clone();
    let ops = throughput(move || queue_round(q.clone())).await?;
    report("queue add + poll + ack", lat, ops);
    queue.clear().await?;

    let mut per_second = Vec::new();
    for subscriptions in [1, 10] {
        let topic = topic_with(&client, run, subscriptions).await?;
        let t = topic.clone();
        let lat = latency(|| {
            let t = t.clone();
            async move {
                t.publish("payload").await?;
                Ok(())
            }
        })
        .await?;
        let t = topic.clone();
        let ops = throughput(move || {
            let t = t.clone();
            async move {
                t.publish("payload").await?;
                Ok(())
            }
        })
        .await?;
        report(&format!("topic publish, {subscriptions} subs"), lat, ops);
        per_second.push(ops);
        topic.delete().await?;
    }
    if let [one, ten] = per_second[..] {
        let ratio = one / ten.max(f64::MIN_POSITIVE);
        println!("publish to 10 subscriptions costs {ratio:.2}× a publish to one (threshold 3×)");
    }
    Ok(())
}
