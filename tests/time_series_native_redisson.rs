//! The rest of Redisson 4.8.0's `RedissonTimeSeriesNativeTest` and `RedissonTimeSeriesNativesTest`, on `redis:8.10-alpine`,
//! one test per Java test (`redisson_<snake_case>`, `redisson_natives_<snake_case>`); the first ones live in
//! `tests/time_series_native.rs`. The RESP3 tests are not ported: redissun reads RESP2 on data connections, so
//! there is no second reply shape to compare. `testAsync` and `testIteratorAsync` are what every test here does.

mod common;

use common::{redis810_client, unique};
use futures::TryStreamExt;
use redissun::time_series_native::{
    Aggregator, Align, BucketTimestamp, DuplicatePolicy, Encoding, Filter, ReadFrom, Reducer,
    Sample,
};
use redissun::{Error, Object, TimeSeriesNative, TimeSeriesNatives};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

async fn native(name: &str) -> TimeSeriesNative {
    redis810_client().await.time_series_native(name.to_string())
}

async fn series() -> TimeSeriesNative {
    native(&unique("tsn")).await
}

fn sample(timestamp: i64, value: f64) -> Sample {
    Sample {
        timestamp,
        values: vec![value],
    }
}

fn stamps(samples: &[Sample]) -> Vec<i64> {
    samples.iter().map(|s| s.timestamp).collect()
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out: Vec<_> = items
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect();
    out.sort();
    out
}

async fn sorted_labels(t: &TimeSeriesNative) -> Vec<(String, String)> {
    let mut labels = t.labels().await.unwrap();
    labels.sort();
    labels
}

async fn fill(t: &TimeSeriesNative, samples: &[(i64, f64)]) {
    for (timestamp, value) in samples {
        t.add(*timestamp, *value).await.unwrap();
    }
}

const THREE: [(i64, f64); 3] = [(1000, 10.0), (2000, 20.0), (3000, 30.0)];

// ---- create and alter ----

#[tokio::test]
async fn redisson_create() {
    let t = series().await;
    t.create().await.unwrap();
    let info = t.info().await.unwrap();
    assert_eq!(info.total_samples, 0);
    assert_eq!(info.chunk_type, Some(Encoding::Compressed));
    assert_eq!(info.retention, Duration::ZERO);
    assert!(info.labels.is_empty());
    assert!(info.rules.is_empty());
    assert_eq!(info.source_key, None);
    assert!(info.chunks.is_empty());
}

#[tokio::test]
async fn redisson_create_with_every_arg() {
    let t = series().await;
    t.create()
        .retention(Duration::from_secs(3600))
        .encoding(Encoding::Uncompressed)
        .chunk_size(128)
        .duplicate_policy(DuplicatePolicy::Last)
        .ignore(Duration::from_millis(5), 0.5)
        .labels([("area", "32"), ("sensor", "a")])
        .await
        .unwrap();
    let info = t.info().await.unwrap();
    assert_eq!(info.retention, Duration::from_secs(3600));
    assert_eq!(info.chunk_type, Some(Encoding::Uncompressed));
    assert_eq!(info.chunk_size, 128);
    assert_eq!(info.duplicate_policy, Some(DuplicatePolicy::Last));
    assert_eq!(info.ignore_max_time_diff, Duration::from_millis(5));
    assert_eq!(info.ignore_max_value_diff, 0.5);
    assert_eq!(
        sorted_labels(&t).await,
        pairs(&[("area", "32"), ("sensor", "a")])
    );
}

#[tokio::test]
async fn redisson_create_label_by_label() {
    let t = series().await;
    t.create()
        .label("area", "32")
        .label("sensor", "a")
        .await
        .unwrap();
    assert_eq!(
        sorted_labels(&t).await,
        pairs(&[("area", "32"), ("sensor", "a")])
    );
}

#[tokio::test]
async fn redisson_create_if_absent_keeps_the_first_labels() {
    let t = series().await;
    assert!(t.try_create().label("area", "32").await.unwrap());
    assert!(!t.try_create().label("area", "99").await.unwrap());
    assert_eq!(sorted_labels(&t).await, pairs(&[("area", "32")]));
}

#[tokio::test]
async fn redisson_create_if_absent_on_a_key_of_another_type() {
    let name = unique("tsn");
    let client = redis810_client().await;
    let bucket = client.bucket::<String>(name.clone());
    bucket.set(&"not a series".to_string()).await.unwrap();
    assert!(!client.time_series_native(name).try_create().await.unwrap());
    assert_eq!(bucket.get().await.unwrap().as_deref(), Some("not a series"));
}

#[tokio::test]
async fn redisson_create_if_absent_no_args() {
    let t = series().await;
    assert!(t.try_create().await.unwrap());
    assert!(t.exists().await.unwrap());
    assert!(!t.try_create().await.unwrap());
}

#[tokio::test]
async fn redisson_alter_replaces_the_labels() {
    let t = series().await;
    t.create()
        .retention(Duration::from_secs(3600))
        .label("area", "32")
        .label("sensor", "a")
        .await
        .unwrap();
    t.alter()
        .retention(Duration::from_secs(7200))
        .duplicate_policy(DuplicatePolicy::Max)
        .label("area", "33")
        .await
        .unwrap();
    let info = t.info().await.unwrap();
    assert_eq!(info.retention, Duration::from_secs(7200));
    assert_eq!(info.duplicate_policy, Some(DuplicatePolicy::Max));
    assert_eq!(info.labels, pairs(&[("area", "33")]));
}

// ---- add, incr_by, decr_by ----

#[tokio::test]
async fn redisson_add() {
    let t = series().await;
    assert_eq!(t.add(1000, 10.0).await.unwrap(), 1000);
    assert_eq!(t.add(2000, 20.0).await.unwrap(), 2000);
    let info = t.info().await.unwrap();
    assert_eq!(info.total_samples, 2);
    assert_eq!(info.first_timestamp, Some(1000));
    assert_eq!(info.last_timestamp, Some(2000));
}

#[tokio::test]
async fn redisson_add_current_reads_back() {
    let t = series().await;
    let before = now();
    assert!(t.add_now(10.0).await.unwrap() >= before - 1000);
    assert_eq!(t.get().await.unwrap().unwrap().value(), 10.0);
}

#[tokio::test]
async fn redisson_add_with_creation_args() {
    let t = series().await;
    t.add(1000, 10.0)
        .retention(Duration::from_secs(3600))
        .duplicate_policy(DuplicatePolicy::Last)
        .label("area", "32")
        .await
        .unwrap();
    let info = t.info().await.unwrap();
    assert_eq!(info.retention, Duration::from_secs(3600));
    assert_eq!(info.labels, pairs(&[("area", "32")]));
}

#[tokio::test]
async fn redisson_add_on_duplicate() {
    let t = series().await;
    t.create()
        .duplicate_policy(DuplicatePolicy::Block)
        .await
        .unwrap();
    t.add(1000, 10.0).await.unwrap();
    assert!(matches!(t.add(1000, 20.0).await, Err(Error::Redis(_))));
    t.add(1000, 20.0)
        .on_duplicate(DuplicatePolicy::Sum)
        .await
        .unwrap();
    assert_eq!(t.get().await.unwrap().unwrap().value(), 30.0);
}

#[tokio::test]
async fn redisson_add_current_sample_args() {
    let t = series().await;
    let before = now();
    assert!(t.add_now(7.0).label("area", "32").await.unwrap() >= before - 1000);
    assert_eq!(sorted_labels(&t).await, pairs(&[("area", "32")]));
}

#[tokio::test]
async fn redisson_add_ignores_near_duplicate() {
    let t = series().await;
    t.create()
        .duplicate_policy(DuplicatePolicy::Last)
        .ignore(Duration::from_millis(100), 5.0)
        .await
        .unwrap();
    t.add(1000, 10.0).await.unwrap();
    assert_eq!(t.add(1050, 12.0).await.unwrap(), 1000);
    assert_eq!(t.info().await.unwrap().total_samples, 1);
    assert_eq!(t.add(1060, 100.0).await.unwrap(), 1060);
    assert_eq!(t.info().await.unwrap().total_samples, 2);
}

#[tokio::test]
async fn redisson_increment_by_now() {
    let t = series().await;
    t.add(1000, 10.0).await.unwrap();
    assert!(t.incr_by(5.0).await.unwrap() > 1000);
    assert_eq!(t.get().await.unwrap().unwrap().value(), 15.0);
}

#[tokio::test]
async fn redisson_increment_by_args() {
    let t = series().await;
    t.add(1000, 10.0).await.unwrap();
    assert_eq!(t.incr_by(5.0).timestamp(2000).await.unwrap(), 2000);
    assert_eq!(t.get().await.unwrap(), Some(sample(2000, 15.0)));
}

#[tokio::test]
async fn redisson_increment_by_creates_series_with_labels() {
    let t = series().await;
    assert!(!t.exists().await.unwrap());
    t.incr_by(3.0)
        .timestamp(1000)
        .label("area", "32")
        .await
        .unwrap();
    assert_eq!(t.get().await.unwrap().unwrap().value(), 3.0);
    assert_eq!(sorted_labels(&t).await, pairs(&[("area", "32")]));
}

#[tokio::test]
async fn redisson_decrement_by_current_timestamp() {
    let t = series().await;
    t.add(1000, 10.0).await.unwrap();
    assert!(t.decr_by(4.0).await.unwrap() > 1000);
    assert_eq!(t.get().await.unwrap().unwrap().value(), 6.0);
}

// ---- get, range ----

#[tokio::test]
async fn redisson_remove_range() {
    let t = series().await;
    fill(&t, &THREE).await;
    assert_eq!(t.remove_range(1500..=2500).await.unwrap(), 1);
    assert_eq!(stamps(&t.range(0..=5000).await.unwrap()), [1000, 3000]);
}

#[tokio::test]
async fn redisson_get_latest_on_empty_series() {
    let t = series().await;
    t.create().await.unwrap();
    assert_eq!(t.get().await.unwrap(), None);
    assert_eq!(t.get().latest().await.unwrap(), None);
}

#[tokio::test]
async fn redisson_get() {
    let t = series().await;
    fill(&t, &[(1000, 10.0), (2000, 20.0)]).await;
    assert_eq!(t.get().await.unwrap(), Some(sample(2000, 20.0)));
}

/// A source and its compaction `<tag>:avg` with an `avg` rule over `bucket`, in one slot.
async fn compacted(bucket: Duration) -> (TimeSeriesNative, TimeSeriesNative) {
    let tag = unique("tsn");
    let src = native(&format!("{{{tag}}}")).await;
    let dst_name = format!("{{{tag}}}:avg");
    let dst = native(&dst_name).await;
    dst.create().await.unwrap();
    src.create().await.unwrap();
    src.create_rule(&dst_name, Aggregator::Avg, bucket)
        .await
        .unwrap();
    (src, dst)
}

#[tokio::test]
async fn redisson_get_latest_on_compaction() {
    let (src, dst) = compacted(Duration::from_secs(10)).await;
    fill(&src, &[(1000, 10.0), (2000, 20.0)]).await;
    assert_eq!(dst.get().await.unwrap(), None);
    assert_eq!(dst.get().latest().await.unwrap(), Some(sample(0, 15.0)));
}

#[tokio::test]
async fn redisson_range_samples() {
    let t = series().await;
    fill(&t, &THREE).await;
    assert_eq!(
        t.range(1000..=3000).await.unwrap(),
        [sample(1000, 10.0), sample(2000, 20.0), sample(3000, 30.0)]
    );
    assert_eq!(t.range(1500..=2500).await.unwrap(), [sample(2000, 20.0)]);
}

#[tokio::test]
async fn redisson_range_reversed() {
    let t = series().await;
    fill(&t, &[(1000, 10.0), (2000, 20.0)]).await;
    assert_eq!(
        stamps(&t.range(0..=5000).rev().await.unwrap()),
        [2000, 1000]
    );
}

#[tokio::test]
async fn redisson_range_args_sentinels() {
    let t = series().await;
    fill(&t, &THREE).await;
    assert_eq!(t.range(..).await.unwrap().len(), 3);
    assert_eq!(stamps(&t.range(2000..).await.unwrap()), [2000, 3000]);
    assert_eq!(stamps(&t.range(..=2000).await.unwrap()), [1000, 2000]);
}

#[tokio::test]
async fn redisson_range_count() {
    let t = series().await;
    fill(&t, &THREE).await;
    assert_eq!(stamps(&t.range(..).count(2).await.unwrap()), [1000, 2000]);
    assert_eq!(
        stamps(&t.range(..).rev().count(2).await.unwrap()),
        [3000, 2000]
    );
}

#[tokio::test]
async fn redisson_range_filter_by_value() {
    let t = series().await;
    fill(&t, &THREE).await;
    assert_eq!(
        t.range(..).filter_by_value(15.0, 25.0).await.unwrap(),
        [sample(2000, 20.0)]
    );
}

#[tokio::test]
async fn redisson_range_filter_by_timestamp() {
    let t = series().await;
    fill(&t, &THREE).await;
    assert_eq!(
        stamps(&t.range(..).filter_by_ts(&[1000, 3000]).await.unwrap()),
        [1000, 3000]
    );
}

#[tokio::test]
async fn redisson_range_single_aggregation() {
    let t = series().await;
    fill(&t, &[(1000, 10.0), (1500, 20.0), (3000, 30.0)]).await;
    assert_eq!(
        t.range(..)
            .aggregate(Duration::from_secs(2), &[Aggregator::Avg])
            .await
            .unwrap(),
        [sample(0, 15.0), sample(2000, 30.0)]
    );
}

#[tokio::test]
async fn redisson_range_multiple_aggregations() {
    let t = series().await;
    fill(&t, &[(1000, 10.0), (1500, 20.0)]).await;
    let samples = t
        .range(..)
        .aggregate(
            Duration::from_secs(2),
            &[Aggregator::Min, Aggregator::Avg, Aggregator::Max],
        )
        .await
        .unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].values, [10.0, 15.0, 20.0]);
}

const ALL_AGGREGATORS: [Aggregator; 15] = [
    Aggregator::Avg,
    Aggregator::Sum,
    Aggregator::Min,
    Aggregator::Max,
    Aggregator::Range,
    Aggregator::Count,
    Aggregator::CountNan,
    Aggregator::CountAll,
    Aggregator::First,
    Aggregator::Last,
    Aggregator::StdP,
    Aggregator::StdS,
    Aggregator::VarP,
    Aggregator::VarS,
    Aggregator::Twa,
];

#[tokio::test]
async fn redisson_range_all_aggregators() {
    let t = series().await;
    fill(&t, &[(1000, 10.0), (1500, 20.0), (1800, 30.0)]).await;
    for aggregator in ALL_AGGREGATORS {
        let samples = t
            .range(..)
            .aggregate(Duration::from_secs(2), &[aggregator])
            .await
            .unwrap();
        if aggregator == Aggregator::CountNan {
            assert!(samples.is_empty());
            assert_eq!(
                t.range(1000..=1800)
                    .aggregate(Duration::from_secs(2), &[aggregator])
                    .empty()
                    .await
                    .unwrap(),
                [sample(0, 0.0)]
            );
            continue;
        }
        assert_eq!(samples.len(), 1, "aggregator {aggregator:?}");
    }
}

#[tokio::test]
async fn redisson_range_empty_buckets() {
    let t = series().await;
    fill(&t, &[(1000, 10.0), (9000, 90.0)]).await;
    let samples = t
        .range(1000..=9000)
        .aggregate(Duration::from_secs(2), &[Aggregator::Avg])
        .empty()
        .await
        .unwrap();
    assert_eq!(samples.len(), 5);
    assert!(samples[1].value().is_nan());
    assert_eq!(samples[4].value(), 90.0);
}

#[tokio::test]
async fn redisson_range_align_and_bucket_timestamp() {
    let t = series().await;
    fill(&t, &[(1000, 10.0), (9000, 90.0)]).await;
    let two = Duration::from_secs(2);
    assert_eq!(
        stamps(
            &t.range(1000..=9000)
                .align(Align::Start)
                .aggregate(two, &[Aggregator::Avg])
                .await
                .unwrap()
        ),
        [1000, 9000]
    );
    assert_eq!(
        stamps(
            &t.range(1000..=9000)
                .align(Align::At(500))
                .aggregate(two, &[Aggregator::Avg])
                .await
                .unwrap()
        ),
        [500, 8500]
    );
    assert_eq!(
        stamps(
            &t.range(1000..=9000)
                .align(Align::End)
                .aggregate(two, &[Aggregator::Avg])
                .bucket_timestamp(BucketTimestamp::End)
                .await
                .unwrap()
        ),
        [3000, 11000]
    );
}

#[tokio::test]
async fn redisson_range_latest_on_compaction() {
    let (src, dst) = compacted(Duration::from_secs(10)).await;
    fill(&src, &[(1000, 10.0), (2000, 20.0)]).await;
    assert!(dst.range(..).await.unwrap().is_empty());
    assert_eq!(dst.range(..).latest().await.unwrap().len(), 1);
}

// ---- read ----

#[tokio::test]
async fn redisson_read_from_a_timestamp() {
    let t = series().await;
    fill(&t, &THREE).await;
    assert_eq!(
        stamps(&t.read(ReadFrom::At(2000)).await.unwrap()),
        [2000, 3000]
    );
}

#[tokio::test]
async fn redisson_read_sentinels_and_max_count() {
    let t = series().await;
    fill(&t, &THREE).await;
    assert_eq!(t.read(ReadFrom::Earliest).await.unwrap().len(), 3);
    assert_eq!(
        t.read(ReadFrom::Earliest).max_count(2).await.unwrap().len(),
        2
    );
    assert_eq!(t.read(ReadFrom::Last).await.unwrap(), [sample(3000, 30.0)]);
    assert!(t.read(ReadFrom::Next).await.unwrap().is_empty());
}

#[tokio::test]
async fn redisson_read_blocking_times_out() {
    let t = series().await;
    t.add(1000, 10.0).await.unwrap();
    let started = std::time::Instant::now();
    let samples = t
        .read(ReadFrom::Next)
        .block(Duration::from_millis(300), 1)
        .await
        .unwrap();
    assert!(samples.is_empty());
    assert!(started.elapsed() >= Duration::from_millis(250));
}

#[tokio::test]
async fn redisson_read_blocking_sees_late_sample() {
    let name = unique("tsn");
    let t = native(&name).await;
    t.add(1000, 10.0).await.unwrap();
    let writer = native(&name).await;
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        writer.add(2000, 20.0).await.unwrap();
    });
    let samples = t
        .read(ReadFrom::Next)
        .block(Duration::from_secs(10), 1)
        .await
        .unwrap();
    assert_eq!(samples, [sample(2000, 20.0)]);
}

#[tokio::test]
async fn redisson_read_blocking_outlasts_the_response_timeout() {
    let t = series().await;
    t.add(1000, 10.0).await.unwrap();
    let started = std::time::Instant::now();
    let samples = t
        .read(ReadFrom::Next)
        .block(Duration::from_millis(4500), 1)
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert!(samples.is_empty());
    assert!(
        elapsed >= Duration::from_millis(4000) && elapsed < Duration::from_secs(12),
        "{elapsed:?}"
    );
}

#[tokio::test]
async fn redisson_block_rejects_a_timeout_that_would_wait_forever() {
    let t = series().await;
    t.create().await.unwrap();
    for timeout in [Duration::ZERO, Duration::from_nanos(500)] {
        let err = t.read(ReadFrom::Next).block(timeout, 1).await.unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");
        assert!(err.to_string().contains("at least 1ms"), "{err}");
    }
}

#[tokio::test]
async fn redisson_blocking_read_on_a_series_named_block() {
    let client = redis810_client().await;
    let tag = unique("tsn");
    // A key spelled like the BLOCK keyword must still be read as a key.
    let t = client.time_series_native(format!("{{{tag}}}BLOCK"));
    t.add(1000, 10.0).await.unwrap();
    let writer = client.time_series_native(format!("{{{tag}}}BLOCK"));
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        writer.add(2000, 20.0).await.unwrap();
    });
    assert_eq!(
        t.read(ReadFrom::Next)
            .block(Duration::from_secs(10), 1)
            .await
            .unwrap(),
        [sample(2000, 20.0)]
    );
}

// ---- rules ----

#[tokio::test]
async fn redisson_create_rule_compacts() {
    let (src, dst) = compacted(Duration::from_secs(2)).await;
    let rules = src.info().await.unwrap().rules;
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].destination, dst.name());
    assert_eq!(rules[0].aggregator, Some(Aggregator::Avg));
    assert_eq!(rules[0].bucket, Duration::from_secs(2));
    assert_eq!(
        dst.info().await.unwrap().source_key.as_deref(),
        Some(src.name())
    );
    fill(&src, &[(1000, 10.0), (1500, 20.0), (5000, 50.0)]).await;
    assert_eq!(dst.range(0..=10_000).await.unwrap(), [sample(0, 15.0)]);
}

#[tokio::test]
async fn redisson_create_rule_with_alignment() {
    let tag = unique("tsn");
    let src = native(&format!("{{{tag}}}")).await;
    let dst_name = format!("{{{tag}}}:avg");
    native(&dst_name).await.create().await.unwrap();
    src.create().await.unwrap();
    src.create_rule(&dst_name, Aggregator::Sum, Duration::from_secs(2))
        .align_timestamp(500)
        .await
        .unwrap();
    assert_eq!(src.info().await.unwrap().rules[0].align_timestamp, 500);
}

// ---- info ----

#[tokio::test]
async fn redisson_debug_info_reports_the_chunks() {
    let name = unique("tsn");
    let t = native(&name).await;
    fill(&t, &[(1000, 10.0), (2000, 20.0)]).await;
    let plain = t.info().await.unwrap();
    assert_eq!(plain.key_self_name, None);
    assert!(plain.chunks.is_empty());
    let info = t.info().debug().await.unwrap();
    assert_eq!(info.key_self_name.as_deref(), Some(name.as_str()));
    assert_eq!(info.chunks.len(), 1);
    let chunk = &info.chunks[0];
    assert_eq!(chunk.start_timestamp, 1000);
    assert_eq!(chunk.end_timestamp, 2000);
    assert_eq!(chunk.samples, 2);
    assert!(chunk.size > 0);
    assert!(chunk.bytes_per_sample > 0.0);
}

#[tokio::test]
async fn redisson_expirable_and_deleted() {
    let t = series().await;
    t.add(1000, 10.0).await.unwrap();
    assert!(t.expire(Duration::from_secs(30)).await.unwrap());
    assert!(t.ttl().await.unwrap().is_some_and(|d| d > Duration::ZERO));
    assert!(t.del().await.unwrap());
    assert!(!t.exists().await.unwrap());
}

#[tokio::test]
async fn redisson_retention_drops_old_samples() {
    let t = series().await;
    t.create()
        .retention(Duration::from_millis(1000))
        .await
        .unwrap();
    fill(&t, &[(1000, 10.0), (3000, 30.0)]).await;
    assert_eq!(t.range(0..=5000).await.unwrap(), [sample(3000, 30.0)]);
}

#[tokio::test]
async fn redisson_sub_millisecond_retention_names_the_problem() {
    let t = series().await;
    let err = t
        .create()
        .retention(Duration::from_nanos(999_999))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("never expires"), "{err}");
    t.create().retention(Duration::ZERO).await.unwrap();
    assert_eq!(t.info().await.unwrap().retention, Duration::ZERO);
}

#[tokio::test]
async fn redisson_align_without_aggregation_is_rejected() {
    let t = series().await;
    t.add(1000, 10.0).await.unwrap();
    let err = t.range(..).align(Align::Start).await.unwrap_err();
    assert!(
        err.to_string().contains("align() requires aggregation()"),
        "{err}"
    );
    assert!(matches!(
        t.range(..).align(Align::At(500)).await,
        Err(Error::Config(_))
    ));
}

#[tokio::test]
async fn redisson_align_needs_the_bound_it_aligns_on() {
    let t = series().await;
    fill(&t, &[(1000, 10.0), (9000, 90.0)]).await;
    let two = Duration::from_secs(2);
    let err = t
        .range(..)
        .align(Align::Start)
        .aggregate(two, &[Aggregator::Avg])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("explicit start"), "{err}");
    let err = t
        .range(1000..)
        .align(Align::End)
        .aggregate(two, &[Aggregator::Avg])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("explicit end"), "{err}");
    assert!(!t
        .range(1000..)
        .align(Align::Start)
        .aggregate(two, &[Aggregator::Avg])
        .await
        .unwrap()
        .is_empty());
}

// Redisson's `testResp3DecodesInfinity` and `testResp3DecodesNegativeInfinity`, on RESP2: the module replies `inf`.
#[tokio::test]
async fn redisson_decodes_infinity() {
    let t = series().await;
    t.add(1000, 1.7e308).await.unwrap();
    t.incr_by(1.7e308).timestamp(2000).await.unwrap();
    assert_eq!(t.get().await.unwrap().unwrap().value(), f64::INFINITY);
    assert_eq!(t.range(0..=5000).await.unwrap()[1].value(), f64::INFINITY);
    let n = series().await;
    n.add(1000, -1.7e308).await.unwrap();
    n.decr_by(1.7e308).timestamp(2000).await.unwrap();
    assert_eq!(n.get().await.unwrap().unwrap().value(), f64::NEG_INFINITY);
}

// ---- add_many, first, len ----

#[tokio::test]
async fn redisson_add_all_reads_back() {
    let t = series().await;
    t.create().await.unwrap();
    assert_eq!(t.add_many(THREE).await.unwrap(), [1000, 2000, 3000]);
    let read: Vec<f64> = t
        .range(0..=5000)
        .await
        .unwrap()
        .iter()
        .map(Sample::value)
        .collect();
    assert_eq!(read, [10.0, 20.0, 30.0]);
}

#[tokio::test]
async fn redisson_add_all_does_not_create_the_series_and_fails() {
    let t = series().await;
    assert!(!t.exists().await.unwrap());
    assert!(matches!(
        t.add_many([(1000, 10.0)]).await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_first() {
    let t = series().await;
    assert!(t.try_create().await.unwrap());
    assert_eq!(t.first().await.unwrap(), None);
    fill(&t, &[(2000, 20.0), (1000, 10.0), (3000, 30.0)]).await;
    assert_eq!(t.first().await.unwrap(), Some(sample(1000, 10.0)));
    assert_eq!(t.get().await.unwrap(), Some(sample(3000, 30.0)));
}

// `firstTimestamp` and `lastTimestamp` are `0` on an empty series in Redisson and `None` here.
#[tokio::test]
async fn redisson_size_and_timestamps() {
    let t = series().await;
    t.create().await.unwrap();
    assert_eq!(t.len().await.unwrap(), 0);
    assert!(t.is_empty().await.unwrap());
    assert_eq!(t.first_timestamp().await.unwrap(), None);
    assert_eq!(t.last_timestamp().await.unwrap(), None);
    fill(&t, &[(1000, 10.0), (5000, 50.0)]).await;
    assert_eq!(t.len().await.unwrap(), 2);
    assert_eq!(t.first_timestamp().await.unwrap(), Some(1000));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(5000));
}

// ---- iter ----

async fn numbered(count: i64) -> TimeSeriesNative {
    let t = series().await;
    for i in 1..=count {
        t.add(i * 1000, i as f64).await.unwrap();
    }
    t
}

#[tokio::test]
async fn redisson_iterator_pages_across_windows_in_order() {
    let t = numbered(25).await;
    let seen: Vec<Sample> = t.iter_with(10).try_collect().await.unwrap();
    assert_eq!(seen.len(), 25);
    assert!(stamps(&seen).windows(2).all(|w| w[0] < w[1]));
    assert_eq!(seen[0].value(), 1.0);
    assert_eq!(seen[24].value(), 25.0);
}

#[tokio::test]
async fn redisson_iterator_when_the_last_window_is_exactly_full() {
    let t = numbered(20).await;
    let seen: Vec<Sample> = t.iter_with(10).try_collect().await.unwrap();
    assert_eq!(seen.len(), 20);
}

#[tokio::test]
async fn redisson_iterator_on_an_empty_series_ends() {
    let t = series().await;
    t.create().await.unwrap();
    let seen: Vec<Sample> = t.iter().try_collect().await.unwrap();
    assert!(seen.is_empty());
}

#[tokio::test]
async fn redisson_iterator_fails_rather_than_truncating_when_the_series_goes() {
    use futures::StreamExt;
    let t = numbered(5).await;
    let mut iter = Box::pin(t.iter_with(1));
    assert_eq!(iter.next().await.unwrap().unwrap().timestamp, 1000);
    assert!(t.del().await.unwrap());
    let mut failed = false;
    while let Some(item) = iter.next().await {
        if item.is_err() {
            failed = true;
            break;
        }
    }
    assert!(
        failed,
        "the iterator ended quietly after the series was deleted"
    );
}

#[tokio::test]
async fn redisson_iterator_is_a_view_not_a_snapshot() {
    use futures::StreamExt;
    let t = series().await;
    fill(&t, &[(1000, 10.0), (2000, 20.0)]).await;
    let mut iter = Box::pin(t.iter_with(1));
    assert_eq!(iter.next().await.unwrap().unwrap().timestamp, 1000);
    t.add(3000, 30.0).await.unwrap();
    assert_eq!(iter.next().await.unwrap().unwrap().timestamp, 2000);
    assert_eq!(iter.next().await.unwrap().unwrap().timestamp, 3000);
    assert!(iter.next().await.is_none());
}

// Redisson's `testIterable` and `testStream`: `iter()` is the one way to walk the series.
#[tokio::test]
async fn redisson_stream() {
    let t = numbered(12).await;
    let all: Vec<Sample> = t.iter().try_collect().await.unwrap();
    assert_eq!(all.iter().map(Sample::value).sum::<f64>(), 78.0);
    let paged: Vec<Sample> = t.iter_with(3).try_collect().await.unwrap();
    assert_eq!(
        stamps(&paged),
        (1..=12).map(|i| i * 1000).collect::<Vec<i64>>()
    );
}

// ---- labels ----

#[tokio::test]
async fn redisson_get_labels_follow_alter() {
    let t = series().await;
    t.create()
        .label("area", "32")
        .label("host", "a")
        .await
        .unwrap();
    assert_eq!(
        sorted_labels(&t).await,
        pairs(&[("area", "32"), ("host", "a")])
    );
    t.alter().label("host", "b").await.unwrap();
    assert_eq!(sorted_labels(&t).await, pairs(&[("host", "b")]));
}

#[tokio::test]
async fn redisson_get_labels_on_an_unlabelled_series() {
    let t = series().await;
    t.create().await.unwrap();
    assert!(t.labels().await.unwrap().is_empty());
}

// `Batch` has no time series view, so `testEveryBatchResponseMatchesItsMethod` and `testInBatch` are not ported.

#[tokio::test]
async fn redisson_samples_are_value_objects() {
    let first = Sample {
        timestamp: 1000,
        values: vec![10.0, 20.0],
    };
    let same = first.clone();
    let other = Sample {
        timestamp: 1000,
        values: vec![10.0, 21.0],
    };
    assert_eq!(first, same);
    assert_ne!(first, other);
    let text = format!("{first:?}");
    assert!(text.contains("1000") && text.contains("20.0"), "{text}");
    assert_eq!(vec![first], [same]);
}

// ---- TimeSeriesNatives ----

/// Redisson's `setUp`: `cpu:1` (`host=a`) holds 10, 20, 30 and `cpu:2` (`host=b`) 100, 200, 300 at 1000, 2000,
/// 3000, both `area=<area>`. Label values are unique per test, so tests do not see each other's series.
struct Setup {
    natives: TimeSeriesNatives,
    area: String,
    cpu1: String,
    cpu2: String,
    host_a: String,
    host_b: String,
}

impl Setup {
    async fn new() -> Self {
        let client = redis810_client().await;
        let area = unique("area");
        let (host_a, host_b) = (format!("{area}-a"), format!("{area}-b"));
        let (cpu1, cpu2) = (unique("cpu1"), unique("cpu2"));
        for (name, host, scale) in [(&cpu1, &host_a, 1.0), (&cpu2, &host_b, 10.0)] {
            let t = client.time_series_native(name.clone());
            t.create()
                .label("area", area.as_str())
                .label("host", host.as_str())
                .await
                .unwrap();
            for (ts, v) in THREE {
                t.add(ts, v * scale).await.unwrap();
            }
        }
        Self {
            natives: client.time_series_natives(),
            area,
            cpu1,
            cpu2,
            host_a,
            host_b,
        }
    }

    fn area(&self) -> Filter {
        Filter::new().eq("area", &self.area)
    }

    fn host_a(&self) -> Filter {
        Filter::new().eq("host", &self.host_a)
    }

    fn sorted_keys<T>(&self, items: &[T], key: impl Fn(&T) -> &str) -> Vec<String> {
        let mut keys: Vec<String> = items.iter().map(|i| key(i).to_string()).collect();
        keys.sort();
        keys
    }

    fn both(&self) -> Vec<String> {
        let mut keys = vec![self.cpu1.clone(), self.cpu2.clone()];
        keys.sort();
        keys
    }
}

fn label<'a>(labels: &'a [(String, Option<String>)], name: &str) -> Option<&'a str> {
    labels
        .iter()
        .find(|(n, _)| n == name)
        .and_then(|(_, v)| v.as_deref())
}

#[tokio::test]
async fn redisson_natives_add_all_per_series() {
    let s = Setup::new().await;
    let added = s
        .natives
        .add_many([
            (s.cpu1.clone(), vec![(4000, 40.0), (5000, 50.0)]),
            (s.cpu2.clone(), vec![(4000, 400.0)]),
        ])
        .await
        .unwrap();
    assert_eq!(
        added,
        [
            (s.cpu1.clone(), vec![4000, 5000]),
            (s.cpu2.clone(), vec![4000])
        ]
    );
    assert_eq!(native(&s.cpu1).await.len().await.unwrap(), 5);
    assert_eq!(native(&s.cpu2).await.len().await.unwrap(), 4);
}

#[tokio::test]
async fn redisson_natives_add_all_does_not_create_series() {
    let s = Setup::new().await;
    assert!(matches!(
        s.natives
            .add_many([
                (s.cpu1.clone(), vec![(4000, 40.0)]),
                (unique("absent"), vec![(4000, 40.0)]),
            ])
            .await,
        Err(Error::Redis(_))
    ));
}

#[tokio::test]
async fn redisson_natives_get_all_without_labels() {
    let s = Setup::new().await;
    let got = s.natives.get(&s.area()).await.unwrap();
    assert_eq!(s.sorted_keys(&got, |g| g.key.as_str()), s.both());
    assert!(got.iter().all(|g| g.labels.is_empty()));
    assert!(got
        .iter()
        .all(|g| g.sample.as_ref().map(|x| x.timestamp) == Some(3000)));
}

#[tokio::test]
async fn redisson_natives_get_all_with_labels() {
    let s = Setup::new().await;
    let got = s.natives.get(&s.area()).with_labels().await.unwrap();
    assert_eq!(got.len(), 2);
    for g in &got {
        assert_eq!(label(&g.labels, "area"), Some(s.area.as_str()));
        let host = if g.key == s.cpu1 {
            &s.host_a
        } else {
            &s.host_b
        };
        assert_eq!(label(&g.labels, "host"), Some(host.as_str()));
    }
}

#[tokio::test]
async fn redisson_natives_get_all_selected_labels() {
    let s = Setup::new().await;
    let got = s
        .natives
        .get(&s.area())
        .selected_labels(&["host", "absent"])
        .await
        .unwrap();
    assert_eq!(got.len(), 2);
    for g in &got {
        let names: Vec<&str> = g.labels.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["host", "absent"]);
        assert_eq!(label(&g.labels, "absent"), None);
    }
}

#[tokio::test]
async fn redisson_natives_get_all_filter_expressions() {
    let s = Setup::new().await;
    let keys = |got: Vec<redissun::time_series_native::SeriesSample>| {
        let mut k: Vec<String> = got.into_iter().map(|g| g.key).collect();
        k.sort();
        k
    };
    assert_eq!(
        keys(
            s.natives
                .get(&s.area().eq("host", &s.host_a))
                .await
                .unwrap()
        ),
        [s.cpu1.as_str()]
    );
    assert_eq!(
        keys(
            s.natives
                .get(&s.area().ne("host", &s.host_a))
                .await
                .unwrap()
        ),
        [s.cpu2.as_str()]
    );
    assert_eq!(
        keys(
            s.natives
                .get(
                    &s.area()
                        .eq_any("host", [s.host_a.as_str(), s.host_b.as_str()])
                )
                .await
                .unwrap()
        ),
        s.both()
    );
}

#[tokio::test]
async fn redisson_natives_range_with_labels() {
    let s = Setup::new().await;
    let ranges = s.natives.range(&s.area(), ..).with_labels().await.unwrap();
    assert_eq!(s.sorted_keys(&ranges, |r| r.key.as_str()), s.both());
    let first = ranges.iter().find(|r| r.key == s.cpu1).unwrap();
    assert_eq!(label(&first.labels, "area"), Some(s.area.as_str()));
    assert_eq!(label(&first.labels, "host"), Some(s.host_a.as_str()));
    assert_eq!(
        first.samples,
        [sample(1000, 10.0), sample(2000, 20.0), sample(3000, 30.0)]
    );
}

#[tokio::test]
async fn redisson_natives_range_reversed() {
    let s = Setup::new().await;
    let ranges = s.natives.range(&s.host_a(), ..).rev().await.unwrap();
    assert_eq!(ranges.len(), 1);
    assert_eq!(ranges[0].key, s.cpu1);
    assert_eq!(stamps(&ranges[0].samples), [3000, 2000, 1000]);
}

async fn cpu1_samples(
    s: &Setup,
    range: redissun::time_series_native::MultiRange<'_>,
) -> Vec<Sample> {
    let ranges = range.await.unwrap();
    assert_eq!(ranges.len(), 1, "host=a selects cpu:1 alone");
    assert_eq!(ranges[0].key, s.cpu1);
    ranges.into_iter().next().unwrap().samples
}

#[tokio::test]
async fn redisson_natives_range_bounds_and_count() {
    let s = Setup::new().await;
    let f = s.host_a();
    assert_eq!(
        stamps(&cpu1_samples(&s, s.natives.range(&f, 2000..=3000)).await),
        [2000, 3000]
    );
    assert_eq!(
        stamps(&cpu1_samples(&s, s.natives.range(&f, 3000..)).await),
        [3000]
    );
    assert_eq!(
        stamps(&cpu1_samples(&s, s.natives.range(&f, ..=1000)).await),
        [1000]
    );
    assert_eq!(
        cpu1_samples(&s, s.natives.range(&f, ..).count(2))
            .await
            .len(),
        2
    );
}

#[tokio::test]
async fn redisson_natives_range_filters() {
    let s = Setup::new().await;
    let f = s.host_a();
    assert_eq!(
        cpu1_samples(&s, s.natives.range(&f, ..).filter_by_value(15.0, 25.0)).await,
        [sample(2000, 20.0)]
    );
    assert_eq!(
        cpu1_samples(&s, s.natives.range(&f, ..).filter_by_ts(&[1000, 3000]))
            .await
            .len(),
        2
    );
}

#[tokio::test]
async fn redisson_natives_range_aggregation() {
    let s = Setup::new().await;
    let f = s.host_a();
    let buckets = cpu1_samples(
        &s,
        s.natives
            .range(&f, ..)
            .aggregate(Duration::from_secs(2), &[Aggregator::Min, Aggregator::Max]),
    )
    .await;
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0].values, [10.0, 10.0]);
    assert_eq!(buckets[1].values, [20.0, 30.0]);
}

#[tokio::test]
async fn redisson_natives_range_group_by_sums() {
    let s = Setup::new().await;
    let groups = s
        .natives
        .range(&s.area(), ..)
        .group_by("area", Reducer::Sum)
        .await
        .unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].key, format!("area={}", s.area));
    assert_eq!(
        groups[0].samples,
        [
            sample(1000, 110.0),
            sample(2000, 220.0),
            sample(3000, 330.0)
        ]
    );
}

#[tokio::test]
async fn redisson_natives_range_all_reducers() {
    let s = Setup::new().await;
    for reducer in [
        Reducer::Avg,
        Reducer::Sum,
        Reducer::Min,
        Reducer::Max,
        Reducer::Range,
        Reducer::Count,
        Reducer::CountNan,
        Reducer::CountAll,
        Reducer::StdP,
        Reducer::StdS,
        Reducer::VarP,
        Reducer::VarS,
    ] {
        let groups = s
            .natives
            .range(&s.area(), ..)
            .group_by("area", reducer)
            .await
            .unwrap();
        assert_eq!(groups.len(), 1, "reducer {reducer:?}");
        assert_eq!(groups[0].key, format!("area={}", s.area));
    }
}

#[tokio::test]
async fn redisson_natives_range_exclude_empty() {
    let client = redis810_client().await;
    let area = unique("area");
    let (cpu3, cpu4) = (unique("cpu3"), unique("cpu4"));
    for name in [&cpu3, &cpu4] {
        client
            .time_series_native(name.clone())
            .create()
            .label("area", area.as_str())
            .await
            .unwrap();
    }
    client
        .time_series_native(cpu4.clone())
        .add(1000, 1.0)
        .await
        .unwrap();
    let natives = client.time_series_natives();
    let filter = Filter::new().eq("area", &area);
    let mut all: Vec<String> = natives
        .range(&filter, ..)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.key)
        .collect();
    all.sort();
    let mut expected = vec![cpu3.clone(), cpu4.clone()];
    expected.sort();
    assert_eq!(all, expected);
    let non_empty: Vec<String> = natives
        .range(&filter, ..)
        .exclude_empty()
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.key)
        .collect();
    assert_eq!(non_empty, [cpu4]);
}

#[tokio::test]
async fn redisson_natives_group_by_and_exclude_empty_are_exclusive() {
    let s = Setup::new().await;
    let err = s
        .natives
        .range(&s.area(), ..)
        .group_by("area", Reducer::Sum)
        .exclude_empty()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("mutually exclusive"), "{err}");
}

#[tokio::test]
async fn redisson_natives_grouped_range_rows() {
    let s = Setup::new().await;
    let keys = [s.cpu1.as_str(), s.cpu2.as_str()];
    let rows = s.natives.grouped_range(&keys, 1000..=3000).await.unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].timestamp, 1000);
    assert_eq!(rows[0].values, [10.0, 100.0]);
    assert_eq!(rows[2].values, [30.0, 300.0]);
    assert_eq!(rows[0].value(), 10.0);
}

#[tokio::test]
async fn redisson_natives_grouped_range_reversed() {
    let s = Setup::new().await;
    let keys = [s.cpu1.as_str(), s.cpu2.as_str()];
    let rows = s
        .natives
        .grouped_range(&keys, 1000..=3000)
        .rev()
        .await
        .unwrap();
    assert_eq!(stamps(&rows), [3000, 2000, 1000]);
}

#[tokio::test]
async fn redisson_natives_grouped_range_fills_missing_with_nan() {
    let s = Setup::new().await;
    let cpu3 = unique("cpu3");
    let t = native(&cpu3).await;
    t.create().await.unwrap();
    t.add(2000, 7.0).await.unwrap();
    let keys = [s.cpu1.as_str(), cpu3.as_str()];
    let rows = s.natives.grouped_range(&keys, 1000..=3000).await.unwrap();
    assert!(rows[0].values[1].is_nan());
    assert_eq!(rows[1].values, [20.0, 7.0]);
    assert!(rows[2].values[1].is_nan());
}

#[tokio::test]
async fn redisson_natives_grouped_range_same_aggregation_for_every_key() {
    let s = Setup::new().await;
    let keys = [s.cpu1.as_str(), s.cpu2.as_str()];
    let rows = s
        .natives
        .grouped_range(&keys, 1000..=3000)
        .aggregate(Duration::from_secs(2), &[Aggregator::Avg])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].values, [10.0, 100.0]);
    assert_eq!(rows[1].values, [25.0, 250.0]);
}

#[tokio::test]
async fn redisson_natives_grouped_range_per_key_aggregations() {
    let s = Setup::new().await;
    let keys = [s.cpu1.as_str(), s.cpu2.as_str()];
    let rows = s
        .natives
        .grouped_range(&keys, 1000..=3000)
        .aggregate_each(
            Duration::from_secs(2),
            &[&[Aggregator::Min, Aggregator::Max], &[Aggregator::Sum]],
        )
        .await
        .unwrap();
    assert_eq!(rows[0].values, [10.0, 10.0, 100.0]);
    assert_eq!(rows[1].values, [20.0, 30.0, 500.0]);
}

#[tokio::test]
async fn redisson_natives_grouped_range_rejects_mismatched_aggregations() {
    let s = Setup::new().await;
    let keys = [s.cpu1.as_str(), s.cpu2.as_str()];
    let err = s
        .natives
        .grouped_range(&keys, 1000..=3000)
        .aggregate_each(Duration::from_secs(2), &[&[Aggregator::Avg]])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("one entry per key"), "{err}");
}

#[tokio::test]
async fn redisson_natives_query_index() {
    let s = Setup::new().await;
    let mut both = s.natives.query_index(&s.area()).await.unwrap();
    both.sort();
    assert_eq!(both, s.both());
    assert_eq!(
        s.natives
            .query_index(&s.area().eq("host", &s.host_b))
            .await
            .unwrap(),
        [s.cpu2.as_str()]
    );
    assert!(s
        .natives
        .query_index(&Filter::new().eq("area", &unique("none")))
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        s.natives.query_index(&Filter::new()).await,
        Err(Error::Config(_))
    ));
}

#[tokio::test]
async fn redisson_natives_label_names_and_values() {
    let s = Setup::new().await;
    let mut names = s.natives.label_names().filter(&s.area()).await.unwrap();
    names.sort();
    assert_eq!(names, ["area", "host"]);
    let all = s.natives.label_names().await.unwrap();
    assert!(all.contains(&"area".to_string()) && all.contains(&"host".to_string()));
    let mut hosts = s
        .natives
        .label_values("host")
        .filter(&s.area())
        .await
        .unwrap();
    hosts.sort();
    assert_eq!(hosts, [s.host_a.clone(), s.host_b.clone()]);
    assert!(s
        .natives
        .label_values("area")
        .await
        .unwrap()
        .contains(&s.area));
}

#[tokio::test]
async fn redisson_natives_group_by_with_several_aggregators_is_exclusive() {
    let s = Setup::new().await;
    let err = s
        .natives
        .range(&s.area(), ..)
        .aggregate(Duration::from_secs(2), &[Aggregator::Avg, Aggregator::Sum])
        .group_by("area", Reducer::Sum)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("mutually exclusive"), "{err}");
    assert_eq!(
        s.natives
            .range(&s.area(), ..)
            .aggregate(Duration::from_secs(2), &[Aggregator::Avg])
            .group_by("area", Reducer::Sum)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn redisson_natives_with_labels_and_selected_labels_are_exclusive() {
    let s = Setup::new().await;
    let err = s
        .natives
        .range(&s.area(), ..)
        .with_labels()
        .selected_labels(&["host"])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("mutually exclusive"), "{err}");
    assert!(matches!(
        s.natives
            .get(&s.area())
            .with_labels()
            .selected_labels(&["host"])
            .await,
        Err(Error::Config(_))
    ));
}

#[tokio::test]
async fn redisson_natives_selected_labels_requires_a_label() {
    let s = Setup::new().await;
    let err = s
        .natives
        .range(&s.area(), ..)
        .selected_labels(&[])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("at least one label"), "{err}");
}

#[tokio::test]
async fn redisson_natives_align_needs_the_bound_it_aligns_on() {
    let s = Setup::new().await;
    let two = Duration::from_secs(2);
    let err = s
        .natives
        .range(&s.area(), ..)
        .align(Align::Start)
        .aggregate(two, &[Aggregator::Avg])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("explicit start"), "{err}");
    let err = s
        .natives
        .range(&s.area(), ..)
        .align(Align::End)
        .aggregate(two, &[Aggregator::Avg])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("explicit end"), "{err}");
    assert_eq!(
        s.natives
            .range(&s.area(), 1000..=3000)
            .align(Align::Start)
            .aggregate(two, &[Aggregator::Avg])
            .await
            .unwrap()
            .len(),
        2
    );
}

// Redisson's `testResp3GroupByLabelsMatchResp2`, the RESP2 half: a group carries the reducer and its sources as labels.
#[tokio::test]
async fn redisson_natives_group_by_labels() {
    let s = Setup::new().await;
    let groups = s
        .natives
        .range(&s.area(), ..)
        .with_labels()
        .group_by("area", Reducer::Sum)
        .await
        .unwrap();
    assert_eq!(groups.len(), 1);
    let labels = &groups[0].labels;
    assert_eq!(label(labels, "area"), Some(s.area.as_str()));
    assert_eq!(label(labels, "__reducer__"), Some("sum"));
    let mut sources: Vec<&str> = label(labels, "__source__").unwrap().split(',').collect();
    sources.sort();
    assert_eq!(sources, s.both());
}

// Redisson's `testResp3AggregatorsEntryIsNotReportedAsALabel`, the RESP2 half.
#[tokio::test]
async fn redisson_natives_aggregators_entry_is_not_reported_as_a_label() {
    let s = Setup::new().await;
    let ranges = s
        .natives
        .range(&s.host_a(), ..)
        .with_labels()
        .aggregate(Duration::from_secs(2), &[Aggregator::Avg])
        .await
        .unwrap();
    let mut names: Vec<&str> = ranges[0].labels.iter().map(|(n, _)| n.as_str()).collect();
    names.sort();
    assert_eq!(names, ["area", "host"]);
}

// ---- cluster ----

#[tokio::test]
async fn redisson_natives_in_cluster_fans_out_and_splits_by_slot() {
    let topology = common::topology::Topology::cluster_on("redis:8.10-alpine").await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let group = unique("g");
    let (a, b) = (format!("{{a}}{group}:1"), format!("{{b}}{group}:2"));
    for name in [&a, &b] {
        client
            .time_series_native(name.clone())
            .create()
            .label("g", group.as_str())
            .await
            .unwrap();
    }
    let natives = client.time_series_natives();
    let added = natives
        .add_many([
            (a.clone(), vec![(1000, 10.0), (3000, 30.0)]),
            (b.clone(), vec![(2000, 20.0)]),
        ])
        .await
        .unwrap();
    assert_eq!(
        added,
        [(a.clone(), vec![1000, 3000]), (b.clone(), vec![2000])]
    );
    let filter = Filter::new().eq("g", &group);
    let mut both = vec![a.clone(), b.clone()];
    both.sort();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let mut index = natives.query_index(&filter).await.unwrap();
        index.sort();
        if index == both || std::time::Instant::now() > deadline {
            assert_eq!(index, both);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        natives.label_values("g").filter(&filter).await.unwrap(),
        [group.as_str()]
    );
    let mut got: Vec<String> = natives
        .get(&filter)
        .await
        .unwrap()
        .into_iter()
        .map(|g| g.key)
        .collect();
    got.sort();
    assert_eq!(got, both);
    let mut ranged: Vec<String> = natives
        .range(&filter, ..)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.key)
        .collect();
    ranged.sort();
    assert_eq!(ranged, both);
    assert_eq!(
        stamps(&natives.grouped_range(&[a.as_str()], ..).await.unwrap()),
        [1000, 3000]
    );
}

/// The plan's Task 12: every `TimeSeriesNative` method on a 3-master cluster.
#[tokio::test]
async fn every_native_operation_runs_on_a_cluster() {
    let topology = common::topology::Topology::cluster_on("redis:8.10-alpine").await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let tag = unique("tsn");
    let src = client.time_series_native(format!("{{{tag}}}"));
    let dst_name = format!("{{{tag}}}:avg");
    let dst = client.time_series_native(dst_name.clone());
    src.create().label("area", tag.as_str()).await.unwrap();
    assert!(!src.try_create().await.unwrap());
    dst.create().await.unwrap();
    src.create_rule(&dst_name, Aggregator::Avg, Duration::from_secs(10))
        .await
        .unwrap();
    src.alter()
        .retention(Duration::from_secs(3600))
        .await
        .unwrap();
    src.add(1000, 1.0).await.unwrap();
    src.add_many([(2000, 2.0), (3000, 3.0)]).await.unwrap();
    src.incr_by(1.0).timestamp(3000).await.unwrap();
    src.decr_by(0.5).timestamp(4000).await.unwrap();
    assert_eq!(src.len().await.unwrap(), 4);
    assert_eq!(src.first().await.unwrap(), Some(sample(1000, 1.0)));
    assert_eq!(src.get().await.unwrap(), Some(sample(4000, 3.5)));
    assert_eq!(src.range(..).await.unwrap().len(), 4);
    assert_eq!(src.read(ReadFrom::At(3000)).await.unwrap().len(), 2);
    let all: Vec<Sample> = src.iter_with(2).try_collect().await.unwrap();
    assert_eq!(all.len(), 4);
    assert!(dst.get().latest().await.unwrap().is_some());
    assert_eq!(
        src.labels().await.unwrap(),
        [("area".to_string(), tag.clone())]
    );
    assert_eq!(src.remove_range(1000..=1000).await.unwrap(), 1);
    src.delete_rule(&dst_name).await.unwrap();
    assert!(src.info().debug().await.unwrap().rules.is_empty());
    assert!(src.expire(Duration::from_secs(60)).await.unwrap());
    assert!(src.del().await.unwrap());
    assert!(dst.del().await.unwrap());
}
