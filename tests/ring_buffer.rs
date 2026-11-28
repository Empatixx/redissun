//! Tests of `RingBuffer`, Redisson's `RRingBuffer`. Ported from Redisson 4.8.0 `RedissonRingBufferTest`
//! (`redisson_<snake_case>`), plus own tests.

mod common;

use common::{client, unique};
use redissun::{Error, Object, RingBuffer};

type Rb = RingBuffer<i32, redissun::JsonCodec>;

async fn buffer(name: &str) -> Rb {
    client().await.ring_buffer(name.to_string())
}

async fn push_all(b: &Rb, values: impl IntoIterator<Item = i32>) {
    for v in values {
        b.push(&v).await.unwrap();
    }
}

#[tokio::test]
async fn redisson_set_capacity() {
    let b = buffer(&unique("rb")).await;
    assert!(b.init_capacity(5).await.unwrap());
    push_all(&b, 0..10).await;
    assert_eq!(b.to_vec().await.unwrap(), [5, 6, 7, 8, 9]);
    b.set_capacity(3).await.unwrap();
    assert_eq!(b.to_vec().await.unwrap(), [7, 8, 9]);
    let b2 = buffer(&unique("rb")).await;
    b2.set_capacity(3).await.unwrap();
    push_all(&b2, 0..10).await;
    assert_eq!(b2.to_vec().await.unwrap(), [7, 8, 9]);
}

#[tokio::test]
async fn redisson_re_set_capacity() {
    let b = buffer(&unique("rb")).await;
    b.init_capacity(3).await.unwrap();
    push_all(&b, 0..3).await;
    assert_eq!(b.len().await.unwrap(), 3);
    b.set_capacity(5).await.unwrap();
    assert_eq!(b.to_vec().await.unwrap(), [0, 1, 2]);
    b.set_capacity(1).await.unwrap();
    assert_eq!(b.to_vec().await.unwrap(), [2]);
    assert_eq!(b.len().await.unwrap(), 1);
}

#[tokio::test]
async fn redisson_add() {
    let b = buffer(&unique("rb")).await;
    assert_eq!(b.capacity().await.unwrap(), 0);
    b.init_capacity(10).await.unwrap();
    assert_eq!(b.capacity().await.unwrap(), 10);
    assert_eq!(b.remaining_capacity().await.unwrap(), 10);
    push_all(&b, 0..10).await;
    assert_eq!(b.to_vec().await.unwrap(), (0..10).collect::<Vec<_>>());
    assert_eq!(b.remaining_capacity().await.unwrap(), 0);
    push_all(&b, (0..5).map(|i| i * 10)).await;
    assert_eq!(
        b.to_vec().await.unwrap(),
        [5, 6, 7, 8, 9, 0, 10, 20, 30, 40]
    );
    for _ in 0..3 {
        b.pop().await.unwrap();
    }
    assert_eq!(b.to_vec().await.unwrap(), [8, 9, 0, 10, 20, 30, 40]);
    assert_eq!(b.capacity().await.unwrap(), 10);
    assert_eq!(b.remaining_capacity().await.unwrap(), 3);
}

#[tokio::test]
async fn redisson_add_all() {
    let b = buffer(&unique("rb")).await;
    b.init_capacity(10).await.unwrap();
    let s: Vec<i32> = (0..10).collect();
    b.extend(&s).await.unwrap();
    assert_eq!(b.to_vec().await.unwrap(), s);
    assert_eq!(b.remaining_capacity().await.unwrap(), 0);
    let more = [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 91, 92, 93];
    b.extend(&more).await.unwrap();
    assert_eq!(
        b.to_vec().await.unwrap(),
        [30, 40, 50, 60, 70, 80, 90, 91, 92, 93]
    );
    assert_eq!(b.pop_many(3).await.unwrap(), [30, 40, 50]);
    assert_eq!(b.to_vec().await.unwrap(), [60, 70, 80, 90, 91, 92, 93]);
    assert_eq!(b.remaining_capacity().await.unwrap(), 3);
}

#[tokio::test]
async fn redisson_clear() {
    let b = buffer(&unique("rb")).await;
    b.init_capacity(10).await.unwrap();
    push_all(&b, 0..10).await;
    b.clear().await.unwrap();
    push_all(&b, 0..10).await;
    assert_eq!(b.to_vec().await.unwrap(), (0..10).collect::<Vec<_>>());
    assert_eq!(b.capacity().await.unwrap(), 10);
}

#[tokio::test]
async fn redisson_read_newest_and_oldest() {
    let b = buffer(&unique("rb")).await;
    b.init_capacity(5).await.unwrap();
    push_all(&b, 0..8).await;
    assert_eq!(b.to_vec().await.unwrap(), [3, 4, 5, 6, 7]);
    assert_eq!(b.newest(3).await.unwrap(), [5, 6, 7]);
    assert_eq!(b.newest(1).await.unwrap(), [7]);
    assert_eq!(b.oldest(3).await.unwrap(), [3, 4, 5]);
    assert_eq!(b.oldest(1).await.unwrap(), [3]);
    assert_eq!(b.newest(100).await.unwrap(), [3, 4, 5, 6, 7]);
    assert_eq!(b.oldest(100).await.unwrap(), [3, 4, 5, 6, 7]);
    assert!(b.newest(0).await.unwrap().is_empty());
    assert!(b.oldest(0).await.unwrap().is_empty());
    assert_eq!(b.len().await.unwrap(), 5);
}

#[tokio::test]
async fn redisson_read_on_empty() {
    let b = buffer(&unique("rb")).await;
    b.init_capacity(5).await.unwrap();
    assert!(b.newest(3).await.unwrap().is_empty());
    assert!(b.oldest(3).await.unwrap().is_empty());
    assert_eq!(b.back().await.unwrap(), None);
}

#[tokio::test]
async fn redisson_peek_last() {
    let b = buffer(&unique("rb")).await;
    b.init_capacity(3).await.unwrap();
    assert_eq!(b.back().await.unwrap(), None);
    push_all(&b, 1..=3).await;
    assert_eq!(b.back().await.unwrap(), Some(3));
    b.push(&4).await.unwrap();
    assert_eq!(b.back().await.unwrap(), Some(4));
    assert_eq!(b.front().await.unwrap(), Some(2));
    assert_eq!(b.to_vec().await.unwrap(), [2, 3, 4]);
}

// Own: without a capacity a push is refused by the server and nothing is stored.
#[tokio::test]
async fn a_push_without_a_capacity_fails() {
    let b = buffer(&unique("rb")).await;
    let err = b.push(&1).await.unwrap_err();
    assert!(matches!(err, Error::Redis(_)), "{err}");
    assert!(err.to_string().contains("capacity is not defined"), "{err}");
    assert!(b.is_empty().await.unwrap());
}

#[tokio::test]
async fn init_capacity_keeps_the_first_and_del_removes_it() {
    let b = buffer(&unique("rb")).await;
    assert!(b.init_capacity(2).await.unwrap());
    assert!(!b.init_capacity(9).await.unwrap());
    assert_eq!(b.capacity().await.unwrap(), 2);
    push_all(&b, 1..=3).await;
    assert!(b.contains(&3).await.unwrap());
    assert!(b.remove_value(&3).await.unwrap());
    assert!(b.del().await.unwrap());
    assert_eq!(b.capacity().await.unwrap(), 0);
}

#[tokio::test]
async fn every_operation_runs_on_a_cluster() {
    let topology = common::topology::Topology::cluster().await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let b: Rb = client.ring_buffer(unique("rb"));
    b.init_capacity(2).await.unwrap();
    b.extend(&[1, 2, 3]).await.unwrap();
    assert_eq!(b.to_vec().await.unwrap(), [2, 3]);
    b.set_capacity(1).await.unwrap();
    assert_eq!(b.remaining_capacity().await.unwrap(), 0);
    assert!(b.del().await.unwrap());
}
