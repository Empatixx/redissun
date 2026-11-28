//! Tests of `BoundedQueue`, Redisson's `RBoundedBlockingQueue`. Redisson 4.8.0 deprecates the object and ships no
//! test for it at the `redisson-4.8.0` tag, so these are redissun's own, one per method and behaviour.

mod common;

use common::{client, unique};
use redissun::{BoundedQueue, Error, Object};
use std::time::{Duration, Instant};
use tokio::time::sleep;

type Bq = BoundedQueue<String, redissun::JsonCodec>;

async fn queue(name: &str, capacity: usize) -> Bq {
    let q: Bq = client().await.bounded_queue(name.to_string());
    assert!(q.init_capacity(capacity).await.unwrap());
    q
}

#[tokio::test]
async fn a_try_push_beyond_the_capacity_is_refused() {
    let q = queue(&unique("bq"), 2).await;
    assert_eq!(q.remaining_capacity().await.unwrap(), 2);
    assert!(q.try_push("a").await.unwrap());
    assert!(q.try_push("b").await.unwrap());
    assert!(!q.try_push("c").await.unwrap());
    assert_eq!(q.remaining_capacity().await.unwrap(), 0);
    assert_eq!(q.to_vec().await.unwrap(), ["a", "b"]);
    assert_eq!(q.pop().await.unwrap().as_deref(), Some("a"));
    assert_eq!(q.remaining_capacity().await.unwrap(), 1);
    assert!(q.try_push("c").await.unwrap());
    assert_eq!(q.to_vec().await.unwrap(), ["b", "c"]);
}

#[tokio::test]
async fn init_capacity_keeps_the_first() {
    let name = unique("bq");
    let q = queue(&name, 3).await;
    assert!(!q.init_capacity(10).await.unwrap());
    assert_eq!(q.remaining_capacity().await.unwrap(), 3);
}

#[tokio::test]
async fn a_push_without_a_capacity_fails() {
    let q: Bq = client().await.bounded_queue(unique("bq"));
    let err = q.try_push("x").await.unwrap_err();
    assert!(err.to_string().contains("has not been set"), "{err}");
    assert_eq!(q.remaining_capacity().await.unwrap(), 0);
    assert!(q.is_empty().await.unwrap());
}

#[tokio::test]
async fn try_extend_adds_all_or_none() {
    let q = queue(&unique("bq"), 3).await;
    assert!(!q.try_extend(["a", "b", "c", "d"]).await.unwrap());
    assert!(q.is_empty().await.unwrap());
    assert!(q.try_extend(["a", "b"]).await.unwrap());
    assert!(!q.try_extend(["c", "d"]).await.unwrap());
    assert!(q.try_extend(["c"]).await.unwrap());
    assert_eq!(q.to_vec().await.unwrap(), ["a", "b", "c"]);
    assert!(!q.try_extend(std::iter::empty::<&str>()).await.unwrap());
}

#[tokio::test]
async fn a_push_waits_for_a_free_place() {
    let name = unique("bq");
    let q = queue(&name, 1).await;
    q.push("first").await.unwrap();
    let consumer: Bq = client().await.bounded_queue(name.clone());
    tokio::spawn(async move {
        sleep(Duration::from_millis(300)).await;
        consumer.pop().await.unwrap();
    });
    let started = Instant::now();
    q.push("second").await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(250));
    assert_eq!(q.to_vec().await.unwrap(), ["second"]);
}

#[tokio::test]
async fn a_push_with_a_timeout_gives_up() {
    let q = queue(&unique("bq"), 1).await;
    q.push("first").await.unwrap();
    let started = Instant::now();
    assert_eq!(
        q.push("second")
            .timeout(Duration::from_millis(300))
            .await
            .unwrap(),
        None
    );
    assert!(started.elapsed() >= Duration::from_millis(250));
    assert_eq!(q.len().await.unwrap(), 1);
    assert_eq!(
        q.push("x").timeout(Duration::ZERO).await.unwrap(),
        None,
        "a zero timeout only tries"
    );
}

#[tokio::test]
async fn pop_wait_takes_a_late_value_and_frees_its_place() {
    let name = unique("bq");
    let q = queue(&name, 1).await;
    let producer: Bq = client().await.bounded_queue(name.clone());
    tokio::spawn(async move {
        sleep(Duration::from_millis(300)).await;
        producer.push("late").await.unwrap();
    });
    assert_eq!(q.pop_wait().await.unwrap(), "late");
    assert_eq!(q.remaining_capacity().await.unwrap(), 1);
    assert_eq!(
        q.pop_wait().timeout(Duration::from_secs(1)).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn pop_back_push_front_wait_moves_and_frees_a_place() {
    let client = client().await;
    let q = queue(&unique("bq"), 2).await;
    let to = client.vec_deque::<String>(unique("bq-to"));
    q.try_extend(["a", "b"]).await.unwrap();
    assert_eq!(
        q.pop_back_push_front_wait(&to).await.unwrap(),
        "b".to_string()
    );
    assert_eq!(to.to_vec().await.unwrap(), ["b"]);
    assert_eq!(q.remaining_capacity().await.unwrap(), 1);
}

#[tokio::test]
async fn pop_many_drain_remove_and_clear_free_their_places() {
    let q = queue(&unique("bq"), 5).await;
    q.try_extend(["a", "b", "c", "d", "e"]).await.unwrap();
    assert_eq!(q.pop_many(2).await.unwrap(), ["a", "b"]);
    assert!(q.pop_many(0).await.unwrap().is_empty());
    assert_eq!(q.remaining_capacity().await.unwrap(), 2);
    assert!(q.remove_value("d").await.unwrap());
    assert!(!q.remove_value("zz").await.unwrap());
    assert_eq!(q.remaining_capacity().await.unwrap(), 3);
    assert!(q.remove_values(["c", "e"]).await.unwrap());
    assert_eq!(q.remaining_capacity().await.unwrap(), 5);
    q.try_extend(["x", "y"]).await.unwrap();
    assert_eq!(q.drain().await.unwrap(), ["x", "y"]);
    assert_eq!(q.remaining_capacity().await.unwrap(), 5);
    q.try_extend(["p", "q"]).await.unwrap();
    q.clear().await.unwrap();
    assert!(q.is_empty().await.unwrap());
    assert_eq!(q.remaining_capacity().await.unwrap(), 5);
}

#[tokio::test]
async fn reads_do_not_change_the_capacity() {
    let q = queue(&unique("bq"), 3).await;
    q.try_extend(["a", "b"]).await.unwrap();
    assert_eq!(q.front().await.unwrap().as_deref(), Some("a"));
    assert!(q.contains("b").await.unwrap());
    assert_eq!(q.len().await.unwrap(), 2);
    assert_eq!(q.remaining_capacity().await.unwrap(), 1);
}

#[tokio::test]
async fn many_producers_never_overfill() {
    let name = unique("bq");
    let q = queue(&name, 10).await;
    let mut producers = Vec::new();
    for p in 0..4 {
        let producer: Bq = client().await.bounded_queue(name.clone());
        producers.push(tokio::spawn(async move {
            for i in 0..10 {
                producer.push(&format!("{p}-{i}")).await.unwrap();
            }
        }));
    }
    let mut taken = 0;
    while taken < 40 {
        assert!(q.len().await.unwrap() <= 10, "the queue overfilled");
        if q.pop_wait()
            .timeout(Duration::from_secs(5))
            .await
            .unwrap()
            .is_some()
        {
            taken += 1;
        }
    }
    for p in producers {
        p.await.unwrap();
    }
    assert_eq!(q.remaining_capacity().await.unwrap(), 10);
}

#[tokio::test]
async fn del_removes_the_capacity() {
    let q = queue(&unique("bq"), 2).await;
    q.try_push("a").await.unwrap();
    assert!(q.del().await.unwrap());
    assert_eq!(q.remaining_capacity().await.unwrap(), 0);
    assert!(matches!(q.try_push("b").await, Err(Error::Redis(_))));
}

#[tokio::test]
async fn every_operation_runs_on_a_cluster() {
    let topology = common::topology::Topology::cluster().await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let q: Bq = client.bounded_queue(unique("bq"));
    q.init_capacity(2).await.unwrap();
    q.push("a").await.unwrap();
    assert!(q.try_push("b").await.unwrap());
    assert!(!q.try_push("c").await.unwrap());
    assert_eq!(q.pop_wait().await.unwrap(), "a");
    assert_eq!(q.drain().await.unwrap(), ["b"]);
    assert_eq!(q.remaining_capacity().await.unwrap(), 2);
    assert!(q.del().await.unwrap());
}
