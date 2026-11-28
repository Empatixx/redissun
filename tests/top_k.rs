//! Tests of `TopK`, Redisson's `RTopK`, on `redis:8.10-alpine`. Ported from Redisson 4.8.0 `RedissonTopKTest`
//! (`redisson_<snake_case>`); the `…Async` tests are what every test here does.

mod common;

use common::{redis810_client, unique};
use redissun::{Error, JsonCodec, Object, TopK};
use std::collections::{HashMap, HashSet};

type Tk = TopK<String, JsonCodec>;

async fn top(k: Option<u64>) -> Tk {
    let t: Tk = redis810_client().await.top_k(unique("topk"));
    if let Some(k) = k {
        t.init(k).await.unwrap();
    }
    t
}

async fn counts(t: &Tk) -> HashMap<String, u64> {
    t.list_with_count().await.unwrap().into_iter().collect()
}

#[tokio::test]
async fn redisson_init() {
    let info = top(Some(50)).await.info().await.unwrap();
    assert_eq!(info.k, 50);
    assert!(info.width > 0 && info.depth > 0 && info.decay > 0.0);
}

#[tokio::test]
async fn redisson_init_with_args() {
    let t = top(None).await;
    t.init(50).width(2000).depth(7).decay(0.925).await.unwrap();
    let info = t.info().await.unwrap();
    assert_eq!((info.k, info.width, info.depth), (50, 2000, 7));
    assert_eq!(info.decay, 0.925);
}

#[tokio::test]
async fn redisson_init_with_partial_args() {
    let t = top(None).await;
    t.init(10).decay(0.8).await.unwrap();
    let info = t.info().await.unwrap();
    assert_eq!((info.k, info.width, info.depth), (10, 8, 7));
    assert_eq!(info.decay, 0.8);
}

#[tokio::test]
async fn redisson_init_duplicate() {
    let t = top(Some(10)).await;
    assert!(matches!(t.init(10).await, Err(Error::Redis(_))));
}

#[tokio::test]
async fn redisson_add_single_no_drop() {
    let t = top(Some(50)).await;
    assert_eq!(t.insert("foo").await.unwrap(), None);
    assert!(t.contains("foo").await.unwrap());
}

#[tokio::test]
async fn redisson_add_bulk_no_drop() {
    let t = top(Some(50)).await;
    let dropped = t.insert_many(["a", "b", "c"]).await.unwrap();
    assert_eq!(dropped, [None, None, None]);
    for v in ["a", "b", "c"] {
        assert!(t.contains(v).await.unwrap());
    }
}

#[tokio::test]
async fn redisson_add_drops_item() {
    let t = top(Some(1)).await;
    for _ in 0..100 {
        t.insert("a").await.unwrap();
    }
    let mut dropped = HashSet::new();
    for _ in 0..1000 {
        if let Some(d) = t.insert("b").await.unwrap() {
            dropped.insert(d);
        }
    }
    assert_eq!(t.list().await.unwrap(), ["b"]);
    assert!(dropped.contains("a"), "{dropped:?}");
}

#[tokio::test]
async fn redisson_increment_by_single() {
    let t = top(Some(50)).await;
    t.incr_by("x", 5).await.unwrap();
    assert_eq!(counts(&t).await.get("x"), Some(&5));
}

#[tokio::test]
async fn redisson_increment_by_bulk() {
    let t = top(Some(50)).await;
    t.incr_by_many([("a", 3), ("b", 7)]).await.unwrap();
    let c = counts(&t).await;
    assert_eq!(c.get("a"), Some(&3));
    assert_eq!(c.get("b"), Some(&7));
}

#[tokio::test]
async fn redisson_contains_single_and_bulk() {
    let t = top(Some(50)).await;
    t.insert("hello").await.unwrap();
    assert!(t.contains("hello").await.unwrap());
    assert!(!t.contains("world").await.unwrap());
    t.insert("b").await.unwrap();
    assert_eq!(
        t.contains_many(["hello", "b", "c"]).await.unwrap(),
        [true, true, false]
    );
}

#[tokio::test]
async fn redisson_count_single_and_bulk() {
    let t = top(Some(50)).await;
    for _ in 0..3 {
        t.insert("foo").await.unwrap();
    }
    assert_eq!(t.count("foo").await.unwrap(), 3);
    assert_eq!(t.count("missing").await.unwrap(), 0);
    t.insert("b").await.unwrap();
    assert_eq!(t.count_many(["foo", "b", "c"]).await.unwrap(), [3, 1, 0]);
}

#[tokio::test]
async fn redisson_list() {
    let t = top(Some(50)).await;
    t.insert_many(["a", "b", "c"]).await.unwrap();
    let mut items = t.list().await.unwrap();
    items.sort();
    assert_eq!(items, ["a", "b", "c"]);
}

#[tokio::test]
async fn redisson_list_fewer_than_k() {
    let t = top(Some(50)).await;
    t.insert("only").await.unwrap();
    assert_eq!(t.list().await.unwrap(), ["only"]);
}

#[tokio::test]
async fn redisson_list_with_count() {
    let t = top(Some(50)).await;
    t.incr_by("a", 4).await.unwrap();
    t.incr_by("b", 2).await.unwrap();
    t.incr_by("c", 1).await.unwrap();
    let list = t.list_with_count().await.unwrap();
    assert_eq!(
        list,
        [
            ("a".to_string(), 4),
            ("b".to_string(), 2),
            ("c".to_string(), 1)
        ]
    );
}

#[tokio::test]
async fn redisson_get_info() {
    let t = top(None).await;
    t.init(25).width(100).depth(5).decay(0.9).await.unwrap();
    let info = t.info().await.unwrap();
    assert_eq!((info.k, info.width, info.depth), (25, 100, 5));
    assert_eq!(info.decay, 0.9);
}

#[tokio::test]
async fn redisson_empty_top_k() {
    let t = top(Some(10)).await;
    assert!(t.list().await.unwrap().is_empty());
    assert!(t.list_with_count().await.unwrap().is_empty());
    assert!(!t.contains("anything").await.unwrap());
}

#[tokio::test]
async fn redisson_delete_key_and_rename() {
    let t = top(Some(10)).await;
    t.insert("val").await.unwrap();
    assert!(t.exists().await.unwrap());
    let to = unique("topk");
    t.rename(&to).await.unwrap();
    let moved: Tk = redis810_client().await.top_k(to);
    assert!(moved.contains("val").await.unwrap());
    assert!(moved.del().await.unwrap());
    assert!(!moved.exists().await.unwrap());
}

#[tokio::test]
async fn redis_7_has_no_top_k() {
    let t: Tk = common::client().await.top_k(unique("topk"));
    assert!(matches!(t.init(3).await, Err(Error::Unsupported(_))));
}
