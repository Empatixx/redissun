//! Tests of `PriorityQueue`, Redisson's `RPriorityQueue`. Ported from Redisson 4.8.0 `RedissonPriorityQueueTest`
//! (`redisson_<snake_case>`), plus own tests.

mod common;

use common::{client, unique};
use futures::TryStreamExt;
use redissun::{Error, Object, PriorityQueue};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

type Pq<V> = PriorityQueue<V, redissun::JsonCodec>;

async fn queue<V: Ord + 'static>(name: &str) -> Pq<V> {
    client().await.priority_queue(name.to_string())
}

async fn reversed(name: &str) -> Pq<i32> {
    client()
        .await
        .priority_queue_by(name.to_string(), "reverse", |a: &i32, b: &i32| b.cmp(a))
}

async fn fill(q: &Pq<i32>, values: &[i32]) {
    for v in values {
        q.push(v).await.unwrap();
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
struct Entry {
    key: String,
    value: i32,
}

impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Entry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}

fn e(key: &str) -> Entry {
    Entry {
        key: key.into(),
        value: 1,
    }
}

#[tokio::test]
async fn redisson_comparable() {
    let q: Pq<Entry> = queue(&unique("pq")).await;
    assert_eq!(q.pop().await.unwrap(), None);
    for k in ["b", "c", "a"] {
        q.push(&e(k)).await.unwrap();
    }
    assert_eq!(q.pop().await.unwrap().unwrap().key, "a");
    assert_eq!(q.pop().await.unwrap().unwrap().key, "b");
}

#[tokio::test]
async fn redisson_poll_last_and_offer_first_to() {
    let client = client().await;
    let q1: Pq<i32> = client.priority_queue(unique("pq"));
    let target = client.vec_deque::<i32>(unique("pq-target"));
    assert_eq!(q1.pop_back_push_front(&target).await.unwrap(), None);
    fill(&q1, &[2, 1, 3]).await;
    let q2: Pq<i32> = client.priority_queue(unique("pq"));
    fill(&q2, &[5, 4, 6]).await;
    let q2_list = client.vec_deque::<i32>(q2.name().to_string());
    assert_eq!(q1.pop_back_push_front(&q2_list).await.unwrap(), Some(3));
    assert_eq!(q2.to_vec().await.unwrap(), [3, 4, 5, 6]);
}

#[tokio::test]
async fn redisson_read_all() {
    let q = queue(&unique("pq")).await;
    fill(&q, &[2, 0, 1, 5]).await;
    assert_eq!(q.to_vec().await.unwrap(), [0, 1, 2, 5]);
}

#[tokio::test]
async fn redisson_iterator_next_next() {
    let q: Pq<String> = queue(&unique("pq")).await;
    q.push(&"1".to_string()).await.unwrap();
    q.push(&"4".to_string()).await.unwrap();
    let all: Vec<String> = q.iter().try_collect().await.unwrap();
    assert_eq!(all, ["1", "4"]);
}

#[tokio::test]
async fn redisson_iterator_remove() {
    let q: Pq<String> = queue(&unique("pq")).await;
    for v in ["1", "4", "2", "5", "3"] {
        q.push(&v.to_string()).await.unwrap();
    }
    assert!(q.remove(&"2".to_string()).await.unwrap());
    assert_eq!(q.to_vec().await.unwrap(), ["1", "3", "4", "5"]);
    assert!(q.retain(|_| false).await.unwrap());
    assert_eq!(q.len().await.unwrap(), 0);
    assert!(q.is_empty().await.unwrap());
}

#[tokio::test]
async fn redisson_iterator_sequence() {
    let q = queue(&unique("pq")).await;
    let values: Vec<i32> = (0..1000).collect();
    q.extend(&values).await.unwrap();
    let all: Vec<i32> = q.iter().try_collect().await.unwrap();
    assert_eq!(all, values);
}

#[tokio::test]
async fn redisson_try_set_comparator() {
    let name = unique("pq");
    let q = reversed(&name).await;
    assert!(q.try_set_comparator().await.unwrap());
    fill(&q, &[1, 2, 3, 4, 5]).await;
    assert_eq!(q.to_vec().await.unwrap(), [5, 4, 3, 2, 1]);
    let natural_named =
        client()
            .await
            .priority_queue_by(name.clone(), "natural", |a: &i32, b: &i32| a.cmp(b));
    assert!(!natural_named.try_set_comparator().await.unwrap());
    assert_eq!(q.to_vec().await.unwrap(), [5, 4, 3, 2, 1]);
    q.clear().await.unwrap();
    assert!(natural_named.try_set_comparator().await.unwrap());
    fill(&natural_named, &[3, 1, 2]).await;
    assert_eq!(natural_named.to_vec().await.unwrap(), [1, 2, 3]);
}

// Own: a handle whose comparator is not the recorded one fails rather than breaking the order.
#[tokio::test]
async fn a_handle_with_another_comparator_is_refused() {
    let name = unique("pq");
    let q = reversed(&name).await;
    assert!(q.try_set_comparator().await.unwrap());
    q.push(&1).await.unwrap();
    let natural: Pq<i32> = queue(&name).await;
    assert!(matches!(natural.push(&2).await, Err(Error::Config(_))));
    assert!(matches!(natural.contains(&1).await, Err(Error::Config(_))));
    assert!(matches!(
        natural.try_set_comparator().await,
        Err(Error::Config(_))
    ));
    assert_eq!(q.to_vec().await.unwrap(), [1]);
}

#[tokio::test]
async fn redisson_sort() {
    let q = queue(&unique("pq")).await;
    fill(&q, &[2, 3, 1, 4, 10, -1, 0]).await;
    assert_eq!(q.to_vec().await.unwrap(), [-1, 0, 1, 2, 3, 4, 10]);
    assert_eq!(q.front().await.unwrap(), Some(-1));
}

#[tokio::test]
async fn redisson_remove() {
    let q = queue(&unique("pq")).await;
    fill(&q, &[5, 3, 1, 2, 4, 1]).await;
    assert!(!q.remove(&0).await.unwrap());
    assert!(q.remove(&3).await.unwrap());
    assert!(q.remove(&1).await.unwrap());
    assert_eq!(q.to_vec().await.unwrap(), [1, 2, 4, 5]);
}

#[tokio::test]
async fn redisson_retain_all() {
    let q = queue(&unique("pq")).await;
    let values: Vec<i32> = (0..200).collect();
    q.extend(&values).await.unwrap();
    assert!(q.retain(|v| [1, 2].contains(v)).await.unwrap());
    assert_eq!(q.len().await.unwrap(), 2);
    assert!(!q.retain(|_| true).await.unwrap());
}

#[tokio::test]
async fn redisson_contains_all() {
    let q = queue(&unique("pq")).await;
    let values: Vec<i32> = (0..200).collect();
    q.extend(&values).await.unwrap();
    assert!(q.contains(&30).await.unwrap() && q.contains(&11).await.unwrap());
    assert!(!q.contains(&711).await.unwrap());
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TestObject(String, String);

fn t(a: &str, b: &str) -> TestObject {
    TestObject(a.into(), b.into())
}

#[tokio::test]
async fn redisson_contains() {
    let q: Pq<TestObject> = queue(&unique("pq")).await;
    for o in [
        t("1", "2"),
        t("1", "2"),
        t("2", "3"),
        t("3", "4"),
        t("5", "6"),
    ] {
        q.push(&o).await.unwrap();
    }
    assert!(q.contains(&t("2", "3")).await.unwrap());
    assert!(q.contains(&t("1", "2")).await.unwrap());
    assert!(!q.contains(&t("1", "9")).await.unwrap());
}

#[tokio::test]
async fn redisson_duplicates() {
    let q: Pq<TestObject> = queue(&unique("pq")).await;
    for o in [
        t("1", "2"),
        t("2", "3"),
        t("5", "6"),
        t("1", "2"),
        t("3", "4"),
    ] {
        q.push(&o).await.unwrap();
    }
    assert_eq!(q.len().await.unwrap(), 5);
    assert_eq!(
        q.to_vec().await.unwrap(),
        [
            t("1", "2"),
            t("1", "2"),
            t("2", "3"),
            t("3", "4"),
            t("5", "6")
        ]
    );
}

#[tokio::test]
async fn redisson_size() {
    let q = queue(&unique("pq")).await;
    fill(&q, &[1, 2, 3, 3, 4, 5, 5]).await;
    assert_eq!(q.len().await.unwrap(), 7);
}

// Own: values that compare equal all stay, next to each other; their order among themselves is not defined, as in
// Redisson, whose binary search inserts after whichever equal value it meets.
#[tokio::test]
async fn equal_values_all_stay_together() {
    let q: Pq<Entry> = queue(&unique("pq")).await;
    q.push(&e("a")).await.unwrap();
    for value in 0..5 {
        q.push(&Entry {
            key: "same".into(),
            value,
        })
        .await
        .unwrap();
    }
    q.push(&e("z")).await.unwrap();
    let all = q.to_vec().await.unwrap();
    assert_eq!(all.first().map(|e| e.key.as_str()), Some("a"));
    assert_eq!(all.last().map(|e| e.key.as_str()), Some("z"));
    let mut same: Vec<i32> = all[1..6].iter().map(|e| e.value).collect();
    same.sort();
    assert_eq!(same, [0, 1, 2, 3, 4]);
}

// Own: pushes from many tasks at once keep the list sorted (the lock serialises them).
#[tokio::test]
async fn concurrent_pushes_keep_the_order() {
    let name = unique("pq");
    let mut tasks = Vec::new();
    for t in 0..8 {
        let q: Pq<i32> = queue(&name).await;
        tasks.push(tokio::spawn(async move {
            for i in 0..25 {
                q.push(&((i * 37 + t * 11) % 200)).await.unwrap();
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    let q: Pq<i32> = queue(&name).await;
    let all = q.to_vec().await.unwrap();
    assert_eq!(all.len(), 200);
    assert!(all.windows(2).all(|w| w[0] <= w[1]), "{all:?}");
}

#[tokio::test]
async fn pop_many_get_and_object_methods() {
    let name = unique("pq");
    let q = reversed(&name).await;
    q.try_set_comparator().await.unwrap();
    fill(&q, &[1, 5, 3]).await;
    assert_eq!(q.get(1).await.unwrap(), Some(3));
    assert_eq!(q.pop_many(2).await.unwrap(), [5, 3]);
    assert!(q.exists().await.unwrap());
    assert!(q.del().await.unwrap());
    assert!(!q.exists().await.unwrap());
    // The recorded comparator went with the data.
    let natural: Pq<i32> = queue(&name).await;
    natural.push(&1).await.unwrap();
}

#[tokio::test]
async fn every_operation_runs_on_a_cluster() {
    let topology = common::topology::Topology::cluster().await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let q: Pq<i32> = client.priority_queue(unique("pq"));
    fill(&q, &[3, 1, 2]).await;
    assert_eq!(q.to_vec().await.unwrap(), [1, 2, 3]);
    assert!(q.remove(&2).await.unwrap());
    assert_eq!(q.pop().await.unwrap(), Some(1));
    assert!(q.del().await.unwrap());
}
