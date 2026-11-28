//! Fault injection for `ReliableQueue` and `ReliablePubSubTopic`: a proxy loses exactly one reply, as when a connection dies
//! after Redis ran the command (between poll and ack, between the dead-letter steps). The nemesis runs, with many clients
//! and random faults, are in `tests/chaos.rs`.

mod common;

use common::cutter::Cutter;
use common::unique;
use redissun::reliable_queue::{Nack, QueueConfig};
use redissun::{Client, DelayStrategy, JsonCodec, ReliablePubSubTopic, ReliableQueue};
use std::time::Duration;
use tokio::time::sleep;

type Q = ReliableQueue<String, JsonCodec>;

const VISIBILITY: Duration = Duration::from_secs(1);

/// Loads every queue script on the server, so the next call of each is one `EVALSHA` the cutter can match.
async fn warm(client: &Client) {
    let q: Q = client.reliable_queue(unique("warm"));
    q.set_config(
        &QueueConfig::new()
            .delivery_limit(1)
            .dead_letter_queue(unique("warm-dlq")),
    )
    .await
    .unwrap();
    q.add("dead").await.unwrap();
    let d = q.poll().await.unwrap().unwrap();
    d.nack(Nack::Failed {
        delay: Duration::ZERO,
    })
    .await
    .unwrap();
    q.add("acked").await.unwrap();
    q.poll().await.unwrap().unwrap().ack().await.unwrap();
    q.add("nacked").await.unwrap();
    q.poll()
        .await
        .unwrap()
        .unwrap()
        .nack(Nack::Rejected)
        .await
        .unwrap();
    let _ = q.unacked_len().await.unwrap();
    let _ = q.list_all().await.unwrap();
}

/// A client through `cutter` that sends every command once: a lost reply is an error, nothing is retried.
async fn no_retry_client(cutter: &Cutter) -> Client {
    Client::builder()
        .url(format!("redis://127.0.0.1:{}", cutter.port))
        .timeout(Duration::from_secs(5))
        .retry_attempts(0)
        .reconnection_delay(DelayStrategy::Constant(Duration::from_millis(50)))
        .ping_connection_interval(Duration::ZERO)
        .build()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_poll_whose_reply_is_lost_is_delivered_again_after_its_visibility() {
    let cutter = Cutter::start().await;
    let client = cutter.client().await;
    warm(&client).await;
    let name = unique("rq");
    let q: Q = client.reliable_queue(name.clone());
    let id = q.add("payload").await.unwrap().unwrap().id;
    cutter.arm(&["EVALSHA", &name]);
    let lost = q.poll().visibility(VISIBILITY).await;
    assert_eq!(cutter.cuts(), 1);
    assert!(lost.is_err(), "a poll is sent once; it answered {lost:?}");
    assert_eq!(q.unacked_len().await.unwrap(), 1);
    sleep(VISIBILITY + Duration::from_millis(500)).await;
    let again = q
        .poll()
        .await
        .unwrap()
        .expect("the message was lost with the poll's reply");
    assert_eq!(again.id, id);
    assert_eq!(again.deliveries, 2);
    assert!(again.ack().await.unwrap());
    assert!(q.poll().await.unwrap().is_none());
    assert_eq!(q.unacked_len().await.unwrap(), 0);
}

#[tokio::test]
async fn an_ack_whose_reply_is_lost_is_retried_and_the_message_does_not_come_back() {
    let cutter = Cutter::start().await;
    let client = cutter.client().await;
    warm(&client).await;
    let name = unique("rq");
    let q: Q = client.reliable_queue(name.clone());
    q.add("payload").await.unwrap();
    let delivery = q.poll().visibility(VISIBILITY).await.unwrap().unwrap();
    cutter.arm(&["EVALSHA", &name]);
    let acked = delivery.ack().await;
    assert_eq!(cutter.cuts(), 1);
    // The retry finds the message acknowledged already, so it may answer `false`; it must not fail.
    assert!(acked.is_ok(), "{acked:?}");
    sleep(VISIBILITY + Duration::from_millis(500)).await;
    assert!(q.poll().await.unwrap().is_none());
    assert_eq!(q.unacked_len().await.unwrap(), 0);
    assert!(q.is_empty().await.unwrap());
}

#[tokio::test]
async fn a_nack_whose_reply_is_lost_redelivers_the_message_once() {
    let cutter = Cutter::start().await;
    let client = cutter.client().await;
    warm(&client).await;
    let name = unique("rq");
    let q: Q = client.reliable_queue(name.clone());
    q.add("payload").await.unwrap();
    let delivery = q.poll().visibility(VISIBILITY).await.unwrap().unwrap();
    cutter.arm(&["EVALSHA", &name]);
    let nacked = delivery
        .nack(Nack::Failed {
            delay: Duration::ZERO,
        })
        .await;
    assert_eq!(cutter.cuts(), 1);
    // A nack is sent once: a retry could nack another consumer's delivery of the same message.
    assert!(
        nacked.is_err(),
        "a nack is sent once; it answered {nacked:?}"
    );
    let again = q.poll().visibility(VISIBILITY).await.unwrap().unwrap();
    assert_eq!(again.payload, "payload");
    assert_eq!(again.deliveries, 2);
    assert!(
        q.poll().await.unwrap().is_none(),
        "the nack was applied twice"
    );
    assert!(again.ack().await.unwrap());
}

#[tokio::test]
async fn a_dead_letter_whose_receive_reply_is_lost_arrives_once() {
    let cutter = Cutter::start().await;
    let client = cutter.client().await;
    warm(&client).await;
    let (name, dlq) = (unique("rq"), unique("rq-dlq"));
    let q: Q = client.reliable_queue(name.clone());
    q.set_config(
        &QueueConfig::new()
            .delivery_limit(1)
            .dead_letter_queue(dlq.clone()),
    )
    .await
    .unwrap();
    q.add("doomed").await.unwrap();
    let delivery = q.poll().await.unwrap().unwrap();
    // The first command naming the dead-letter queue is its `RECEIVE`; its reply is lost and it is sent again.
    cutter.arm(&["EVALSHA", &dlq]);
    delivery
        .nack(Nack::Failed {
            delay: Duration::ZERO,
        })
        .await
        .unwrap();
    assert_eq!(cutter.cuts(), 1);
    let dead: Q = client.reliable_queue(dlq);
    let letters = dead.list_all().await.unwrap();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].payload, "doomed");
    assert!(q.is_empty().await.unwrap());
    assert_eq!(q.unacked_len().await.unwrap(), 0);
}

#[tokio::test]
async fn a_crash_between_the_dead_letter_steps_is_finished_by_a_later_call() {
    let cutter = Cutter::start().await;
    let client = no_retry_client(&cutter).await;
    warm(&client).await;
    let (name, dlq) = (unique("rq"), unique("rq-dlq"));
    let q: Q = client.reliable_queue(name.clone());
    q.set_config(
        &QueueConfig::new()
            .delivery_limit(1)
            .dead_letter_queue(dlq.clone()),
    )
    .await
    .unwrap();
    q.add("doomed").await.unwrap();
    let delivery = q.poll().await.unwrap().unwrap();
    // `RECEIVE` runs, its reply is lost, and nothing retries it: the source still holds the letter.
    cutter.arm(&["EVALSHA", &dlq]);
    let crashed = delivery
        .nack(Nack::Failed {
            delay: Duration::ZERO,
        })
        .await;
    assert_eq!(cutter.cuts(), 1);
    assert!(crashed.is_err(), "{crashed:?}");
    let dead: Q = client.reliable_queue(dlq);
    assert_eq!(dead.list_all().await.unwrap().len(), 1);
    // The next poll of the source repeats the move; the target skips the id it has.
    assert!(q.poll().await.unwrap().is_none());
    let letters = dead.list_all().await.unwrap();
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert!(q.is_empty().await.unwrap());
    assert_eq!(q.unacked_len().await.unwrap(), 0);
}

#[tokio::test]
async fn a_publish_whose_reply_is_lost_reaches_every_subscription_once() {
    let cutter = Cutter::start().await;
    let client = cutter.client().await;
    let name = unique("rt");
    let t: ReliablePubSubTopic<String, JsonCodec> = client.reliable_pubsub_topic(name.clone());
    let a = t.create_subscription().name("a").await.unwrap();
    let b = t.create_subscription().name("b").await.unwrap();
    // Loads the publish and pull scripts.
    t.publish("warm").await.unwrap();
    for sub in [&a, &b] {
        let c = sub.pull_consumer().await.unwrap();
        c.pull().await.unwrap().unwrap().ack().await.unwrap();
    }
    cutter.arm(&["EVALSHA", &name]);
    let lost = t.publish("lost-reply").await;
    assert_eq!(cutter.cuts(), 1);
    assert!(
        lost.is_err(),
        "a publish is sent once; it answered {lost:?}"
    );
    for sub in [&a, &b] {
        let c = sub.pull_consumer().await.unwrap();
        let got = c.pull_many(10).await.unwrap();
        let payloads: Vec<&str> = got.iter().map(|d| d.payload.as_str()).collect();
        assert_eq!(payloads, ["lost-reply"], "subscription {}", sub.name());
    }
}

#[tokio::test]
async fn a_pull_whose_reply_is_lost_comes_back_to_that_subscription_only() {
    let cutter = Cutter::start().await;
    let client = cutter.client().await;
    let name = unique("rt");
    let t: ReliablePubSubTopic<String, JsonCodec> = client.reliable_pubsub_topic(name.clone());
    let a = t
        .create_subscription()
        .name("a")
        .visibility(VISIBILITY)
        .await
        .unwrap();
    let b = t.create_subscription().name("b").await.unwrap();
    t.publish("warm").await.unwrap();
    let ca = a.pull_consumer().await.unwrap();
    let cb = b.pull_consumer().await.unwrap();
    ca.pull().await.unwrap().unwrap().ack().await.unwrap();
    cb.pull().await.unwrap().unwrap().ack().await.unwrap();
    t.publish("m").await.unwrap();
    cutter.arm(&["EVALSHA", &name]);
    assert!(ca.pull().await.is_err());
    assert_eq!(cutter.cuts(), 1);
    let other = cb.pull().await.unwrap().unwrap();
    assert_eq!(other.payload, "m");
    assert_eq!(other.deliveries, 1);
    sleep(VISIBILITY + Duration::from_millis(500)).await;
    let again = ca.pull().await.unwrap().unwrap();
    assert_eq!(again.payload, "m");
    assert_eq!(again.deliveries, 2);
}
