//! Tests of `CuckooFilter`, Redisson's `RCuckooFilter`, on `redis:8.10-alpine`. Ported from Redisson 4.8.0
//! `RedissonCuckooFilterTest` (`redisson_<snake_case>`); the `…Async` tests are what every test here does.

mod common;

use common::{redis810_client, unique};
use redissun::{CuckooFilter, Error, JsonCodec, Object};

type Cf = CuckooFilter<String, JsonCodec>;

async fn cf(capacity: Option<u64>) -> Cf {
    let f: Cf = redis810_client().await.cuckoo_filter(unique("cf"));
    if let Some(capacity) = capacity {
        f.init(capacity).await.unwrap();
    }
    f
}

#[tokio::test]
async fn redisson_init() {
    let f = cf(Some(1000)).await;
    let info = f.info().await.unwrap();
    assert_eq!(info.items_inserted, 0);
    assert!(info.buckets > 0);
}

#[tokio::test]
async fn redisson_init_with_args() {
    let f = cf(None).await;
    f.init(1000)
        .bucket_size(4)
        .max_iterations(500)
        .expansion(2)
        .await
        .unwrap();
    let info = f.info().await.unwrap();
    assert_eq!(info.items_inserted, 0);
    assert_eq!(info.bucket_size, 4);
    assert_eq!(info.max_iterations, 500);
    assert_eq!(info.expansion, 2);
}

#[tokio::test]
async fn redisson_init_with_bucket_size_only() {
    let f = cf(None).await;
    f.init(5000).bucket_size(8).await.unwrap();
    assert_eq!(f.info().await.unwrap().bucket_size, 8);
}

#[tokio::test]
async fn redisson_init_duplicate() {
    let f = cf(Some(100)).await;
    assert!(matches!(f.init(100).await, Err(Error::Redis(_))));
}

#[tokio::test]
async fn redisson_add() {
    let f = cf(Some(1000)).await;
    assert!(f.insert("foo").await.unwrap());
    assert!(f.contains("foo").await.unwrap());
}

#[tokio::test]
async fn redisson_add_duplicate() {
    let f = cf(Some(1000)).await;
    f.insert("foo").await.unwrap();
    assert!(f.insert("foo").await.unwrap());
    assert_eq!(f.count("foo").await.unwrap(), 2);
}

#[tokio::test]
async fn redisson_add_multiple_elements() {
    let f = cf(Some(10_000)).await;
    for i in 0..100 {
        f.insert(&format!("item{i}")).await.unwrap();
    }
    assert_eq!(f.info().await.unwrap().items_inserted, 100);
}

#[tokio::test]
async fn redisson_add_bulk() {
    let f = cf(Some(1000)).await;
    assert_eq!(
        f.insert_many(["a", "b", "c"]).await.unwrap(),
        [true, true, true]
    );
    for v in ["a", "b", "c"] {
        assert!(f.contains(v).await.unwrap());
    }
}

#[tokio::test]
async fn redisson_add_bulk_with_capacity() {
    let f = cf(None).await;
    assert_eq!(
        f.insert_many(["x", "y"]).capacity(5000).await.unwrap(),
        [true, true]
    );
}

#[tokio::test]
async fn redisson_add_bulk_no_create() {
    let f = cf(None).await;
    assert!(matches!(
        f.insert_many(["a", "b"]).no_create().await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_add_bulk_no_create_existing_filter() {
    let f = cf(Some(1000)).await;
    assert_eq!(
        f.insert_many(["a", "b"]).no_create().await.unwrap(),
        [true, true]
    );
}

#[tokio::test]
async fn redisson_add_if_absent() {
    let f = cf(Some(1000)).await;
    assert!(f.try_insert("foo").await.unwrap());
    assert!(!f.try_insert("foo").await.unwrap());
    assert_eq!(f.count("foo").await.unwrap(), 1);
}

#[tokio::test]
async fn redisson_add_if_absent_new_element() {
    let f = cf(Some(1000)).await;
    assert!(f.try_insert("alpha").await.unwrap());
    assert!(f.try_insert("beta").await.unwrap());
    assert!(!f.try_insert("alpha").await.unwrap());
}

#[tokio::test]
async fn redisson_add_if_absent_bulk() {
    let f = cf(Some(1000)).await;
    f.insert("a").await.unwrap();
    assert_eq!(
        f.insert_many(["a", "b", "c"]).if_absent().await.unwrap(),
        [false, true, true]
    );
}

#[tokio::test]
async fn redisson_add_if_absent_bulk_all_new() {
    let f = cf(Some(1000)).await;
    assert_eq!(
        f.insert_many(["x", "y", "z"]).if_absent().await.unwrap(),
        [true; 3]
    );
}

#[tokio::test]
async fn redisson_add_if_absent_bulk_no_create() {
    let f = cf(None).await;
    assert!(matches!(
        f.insert_many(["a"]).if_absent().no_create().await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_exists_and_after_remove() {
    let f = cf(Some(1000)).await;
    f.insert("hello").await.unwrap();
    assert!(f.contains("hello").await.unwrap());
    assert!(!f.contains("world").await.unwrap());
    f.remove("hello").await.unwrap();
    assert!(!f.contains("hello").await.unwrap());
}

#[tokio::test]
async fn redisson_exists_bulk() {
    let f = cf(Some(1000)).await;
    f.insert("a").await.unwrap();
    f.insert("b").await.unwrap();
    assert_eq!(
        f.contains_many(["a", "b", "c", "d"]).await.unwrap(),
        [true, true, false, false]
    );
    assert_eq!(f.contains_many(["x", "y", "z"]).await.unwrap(), [false; 3]);
    assert_eq!(f.contains_many(["a"]).await.unwrap(), [true]);
    assert!(f
        .contains_many(Vec::<&str>::new())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn redisson_remove() {
    let f = cf(Some(1000)).await;
    f.insert("foo").await.unwrap();
    assert!(f.remove("foo").await.unwrap());
    assert!(!f.contains("foo").await.unwrap());
    assert!(!f.remove("doesNotExist").await.unwrap());
}

#[tokio::test]
async fn redisson_remove_one_of_duplicates() {
    let f = cf(Some(1000)).await;
    f.insert("foo").await.unwrap();
    f.insert("foo").await.unwrap();
    assert_eq!(f.count("foo").await.unwrap(), 2);
    f.remove("foo").await.unwrap();
    assert_eq!(f.count("foo").await.unwrap(), 1);
    assert!(f.contains("foo").await.unwrap());
}

#[tokio::test]
async fn redisson_count() {
    let f = cf(Some(1000)).await;
    assert_eq!(f.count("foo").await.unwrap(), 0);
    for expected in 1..=3 {
        f.insert("foo").await.unwrap();
        assert_eq!(f.count("foo").await.unwrap(), expected);
    }
}

#[tokio::test]
async fn redisson_get_info() {
    let f = cf(None).await;
    f.init(1000)
        .bucket_size(4)
        .max_iterations(100)
        .expansion(2)
        .await
        .unwrap();
    for v in ["a", "b", "c"] {
        f.insert(v).await.unwrap();
    }
    let info = f.info().await.unwrap();
    assert!(info.size > 0);
    assert!(info.buckets > 0);
    assert!(info.filters >= 1);
    assert_eq!(info.items_inserted, 3);
    assert_eq!(info.items_deleted, 0);
    assert_eq!(info.bucket_size, 4);
    assert_eq!(info.expansion, 2);
    assert_eq!(info.max_iterations, 100);
}

#[tokio::test]
async fn redisson_get_info_after_delete() {
    let f = cf(Some(1000)).await;
    f.insert("a").await.unwrap();
    f.insert("b").await.unwrap();
    assert_eq!(f.info().await.unwrap().items_inserted, 2);
    f.remove("a").await.unwrap();
    assert_eq!(f.info().await.unwrap().items_deleted, 1);
}

#[tokio::test]
async fn redisson_get_info_defaults() {
    let info = cf(Some(1000)).await.info().await.unwrap();
    assert_eq!(info.bucket_size, 2);
    assert_eq!(info.max_iterations, 20);
    assert_eq!(info.expansion, 1);
}

#[tokio::test]
async fn redisson_empty_filter() {
    let f = cf(Some(100)).await;
    assert!(!f.contains("anything").await.unwrap());
    assert_eq!(f.count("anything").await.unwrap(), 0);
    assert!(!f.remove("anything").await.unwrap());
}

#[tokio::test]
async fn redisson_large_capacity() {
    let f = cf(Some(100_000)).await;
    let items: Vec<String> = (0..1000).map(|i| format!("element-{i}")).collect();
    f.insert_many(&items).await.unwrap();
    assert!(f
        .contains_many(&items)
        .await
        .unwrap()
        .into_iter()
        .all(|b| b));
    assert_eq!(f.info().await.unwrap().items_inserted, 1000);
}

#[tokio::test]
async fn redisson_delete_key_and_rename() {
    let f = cf(Some(1000)).await;
    f.insert("val").await.unwrap();
    assert!(f.exists().await.unwrap());
    let to = unique("cf");
    f.rename(&to).await.unwrap();
    let moved: Cf = redis810_client().await.cuckoo_filter(to);
    assert!(moved.contains("val").await.unwrap());
    assert!(moved.del().await.unwrap());
    assert!(!moved.exists().await.unwrap());
}

#[tokio::test]
async fn redis_7_has_no_cuckoo_filter() {
    let f: Cf = common::client().await.cuckoo_filter(unique("cf"));
    assert!(matches!(f.insert("x").await, Err(Error::Unsupported(_))));
}
