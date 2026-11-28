//! Tests of `BloomFilterNative`, Redisson's `RBloomFilterNative`, on `redis:8.10-alpine`. Ported from Redisson 4.8.0
//! `RedissonBloomFilterNativeTest` (`redisson_<snake_case>`), plus own tests.

mod common;

use common::{redis810_client, unique};
use redissun::probabilistic::BloomFilterInfoField;
use redissun::{BloomFilterNative, Error, Object};

async fn bf(name: &str) -> BloomFilterNative {
    redis810_client()
        .await
        .bloom_filter_native(name.to_string())
}

#[tokio::test]
async fn redisson_init() {
    bf(&unique("bf")).await.init(0.01, 1000).await.unwrap();
    let option = bf(&unique("bf")).await;
    option.init(0.01, 1000).expansion(2).await.unwrap();
    assert!(option.del().await.unwrap());
    option.init(0.01, 1000).non_scaling().await.unwrap();
    assert!(option.del().await.unwrap());
    option.init(0.01, 1000).await.unwrap();
    assert!(option.del().await.unwrap());
}

#[tokio::test]
async fn redisson_init_failure() {
    let f = bf(&unique("bf")).await;
    assert!(matches!(f.init(0.0, 1000).await, Err(Error::Config(_))));
    assert!(matches!(f.init(1.0, 1000).await, Err(Error::Config(_))));
    assert!(matches!(f.init(2.0, 0).await, Err(Error::Config(_))));
    f.init(0.5, 14).await.unwrap();
    assert!(matches!(f.init(0.5, 14).await, Err(Error::Redis(_))));
}

#[tokio::test]
async fn redisson_init_failure2() {
    let f = bf(&unique("bf")).await;
    assert!(matches!(
        f.init(0.0, 1000).expansion(2).await,
        Err(Error::Config(_))
    ));
    assert!(!f.del().await.unwrap());
    assert!(matches!(
        f.init(1.0, 1000).expansion(2).await,
        Err(Error::Config(_))
    ));
    assert!(matches!(
        f.init(0.5, 1000).expansion(1).await,
        Err(Error::Config(_))
    ));
    assert!(matches!(
        f.init(0.5, 1000).expansion(2).non_scaling().await,
        Err(Error::Config(_))
    ));
    assert!(!f.del().await.unwrap());
}

#[tokio::test]
async fn redisson_info() {
    let f = bf(&unique("bf")).await;
    f.init(0.1, 1000).expansion(2).await.unwrap();
    let info = f.info().await.unwrap();
    assert_eq!(info.capacity, 1000);
    assert!(info.size > 0);
    assert_eq!(info.filters, 1);
    assert_eq!(info.expansion, Some(2));
    assert_eq!(info.items, 0);
    assert_eq!(
        f.info_field(BloomFilterInfoField::Capacity).await.unwrap(),
        1000
    );
    assert!(f.info_field(BloomFilterInfoField::Size).await.unwrap() > 0);
    assert_eq!(
        f.info_field(BloomFilterInfoField::Filters).await.unwrap(),
        1
    );
    assert_eq!(
        f.info_field(BloomFilterInfoField::Expansion).await.unwrap(),
        2
    );
    assert_eq!(f.info_field(BloomFilterInfoField::Items).await.unwrap(), 0);
}

#[tokio::test]
async fn redisson_info_failure() {
    let f = bf(&unique("bf")).await;
    assert!(matches!(f.info().await, Err(Error::Redis(_))));
    assert!(matches!(
        f.info_field(BloomFilterInfoField::Capacity).await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_count() {
    let f = bf(&unique("bf")).await;
    assert_eq!(f.len().await.unwrap(), 0);
    f.init(0.1, 1000).expansion(2).await.unwrap();
    assert_eq!(f.len().await.unwrap(), 0);
}

#[tokio::test]
async fn redisson_add() {
    let f = bf(&unique("bf")).await;
    assert!(f.insert("1").await.unwrap());
    assert_eq!(f.len().await.unwrap(), 1);
    assert!(f.del().await.unwrap());
    assert_eq!(f.len().await.unwrap(), 0);
    f.init(0.5, 10).await.unwrap();
    assert!(f.insert("1").await.unwrap());
    assert_eq!(f.len().await.unwrap(), 1);
    assert!(!f.insert("1").await.unwrap());
}

#[tokio::test]
async fn redisson_multi_add() {
    let f = bf(&unique("bf")).await;
    assert_eq!(
        f.insert_many(["1", "2", "3"]).await.unwrap(),
        [true, true, true]
    );
    assert_eq!(f.len().await.unwrap(), 3);
    assert!(f.del().await.unwrap());
    f.init(0.01, 100).await.unwrap();
    assert_eq!(f.insert_many(["1", "2", "3"]).await.unwrap(), [true; 3]);
    assert_eq!(f.len().await.unwrap(), 3);
    assert_eq!(
        f.insert_many(["4", "2", "6"]).await.unwrap(),
        [true, false, true]
    );
    assert!(f.insert_many(Vec::<&str>::new()).await.unwrap().is_empty());
}

#[tokio::test]
async fn redisson_exists() {
    let f = bf(&unique("bf")).await;
    f.init(0.5, 10).await.unwrap();
    assert!(!f.contains("1").await.unwrap());
    assert!(f.insert("1").await.unwrap());
    assert!(f.contains("1").await.unwrap());
}

#[tokio::test]
async fn redisson_multi_exists() {
    let f = bf(&unique("bf")).await;
    f.init(0.5, 10).await.unwrap();
    f.insert_many(["1", "2", "3"]).await.unwrap();
    assert_eq!(f.len().await.unwrap(), 3);
    let found = f.contains_many(["4", "2", "6"]).await.unwrap();
    assert!(found[1], "{found:?}");
}

#[tokio::test]
async fn redisson_insert() {
    let f = bf(&unique("bf")).await;
    f.init(0.001, 10).await.unwrap();
    f.insert_with(["1", "2", "3"]).expansion(2).await.unwrap();
    assert_eq!(f.len().await.unwrap(), 3);
    assert_eq!(
        f.info_field(BloomFilterInfoField::Expansion).await.unwrap(),
        2
    );
    // The options only shape a filter the call creates.
    f.insert_with(["4", "5", "6"]).expansion(4).await.unwrap();
    assert_eq!(f.len().await.unwrap(), 6);
    assert_eq!(
        f.info_field(BloomFilterInfoField::Expansion).await.unwrap(),
        2
    );
}

#[tokio::test]
async fn redisson_over_capacity() {
    let f = bf(&unique("bf")).await;
    f.init(0.01, 3).await.unwrap();
    for item in ["1", "2", "3"] {
        assert!(f.insert(item).await.unwrap());
    }
    assert_eq!(f.len().await.unwrap(), 3);
    assert!(f.insert("4").await.unwrap());
    assert_eq!(f.len().await.unwrap(), 4);
    assert_eq!(
        f.info_field(BloomFilterInfoField::Filters).await.unwrap(),
        2
    );
}

#[tokio::test]
async fn redisson_scan_dump_and_load_chunk() {
    let f = bf(&unique("bf")).await;
    f.insert("item1").await.unwrap();
    let (first, data1) = f.scan_dump(0).await.unwrap();
    assert!(!data1.is_empty());
    let (second, data2) = f.scan_dump(first).await.unwrap();
    assert!(!data2.is_empty());
    assert!(f.del().await.unwrap());
    assert_eq!(f.len().await.unwrap(), 0);
    f.load_chunk(first, &data1).await.unwrap();
    f.load_chunk(second, &data2).await.unwrap();
    assert_eq!(f.len().await.unwrap(), 1);
    assert!(f.contains("item1").await.unwrap());
}

// Own: insert_with creates the filter with its options, and no_create refuses a missing one.
#[tokio::test]
async fn insert_with_creates_or_refuses() {
    let f = bf(&unique("bf")).await;
    assert!(matches!(
        f.insert_with(["a"]).no_create().await,
        Err(Error::Redis(_))
    ));
    assert!(matches!(
        f.insert_with(["a"]).no_create().capacity(10).await,
        Err(Error::Config(_))
    ));
    assert_eq!(
        f.insert_with(["a", "b"])
            .capacity(50)
            .error_rate(0.01)
            .non_scaling()
            .await
            .unwrap(),
        [true, true]
    );
    let info = f.info().await.unwrap();
    assert_eq!(info.capacity, 50);
    assert_eq!(info.expansion, None);
}

// Own: byte items and string items are the same bytes, as Redisson's StringCodec sends them.
#[tokio::test]
async fn items_are_their_bytes() {
    let f = bf(&unique("bf")).await;
    f.insert(b"raw".as_slice()).await.unwrap();
    assert!(f.contains("raw").await.unwrap());
    assert!(f.contains(String::from("raw")).await.unwrap());
}

#[tokio::test]
async fn redis_7_has_no_bloom_filter() {
    let f = common::client().await.bloom_filter_native(unique("bf"));
    match f.insert("x").await {
        Err(Error::Unsupported(m)) => assert!(m.contains("Redis 8.0"), "{m}"),
        other => panic!("{other:?}"),
    }
}
