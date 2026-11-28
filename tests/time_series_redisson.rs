//! The rest of Redisson 4.8.0's `RedissonTimeSeriesTest`, ported one test per Java test (`redisson_<snake_case>`);
//! the first ones live in `tests/time_series.rs`. Redisson's default codec is `JsonCodec` here ([`ts`]) and its
//! `numeric(name)` (a `StringCodec` series) is [`numeric`]. Counts are `usize`, so Redisson's negative counts are not
//! ported; `Duration` cannot be negative, so negative times to live are not either.

mod common;

use common::{client, raw_command, unique};
use futures::TryStreamExt;
use redissun::time_series::Aggregation;
use redissun::{Error, JsonCodec, Object, StringCodec, TimeSeries, TimeSeriesEntry};
use std::time::Duration;
use tokio::time::sleep;

type Ts = TimeSeries<String, String, JsonCodec>;
type Num = TimeSeries<String, String, StringCodec>;

async fn ts(name: &str) -> Ts {
    client().await.time_series(name.to_string())
}

async fn numeric(name: &str) -> Num {
    client()
        .await
        .with_codec(StringCodec)
        .time_series(name.to_string())
}

fn entry(timestamp: i64, value: &str) -> TimeSeriesEntry<String, String> {
    TimeSeriesEntry::from((timestamp, value.to_string()))
}

fn labelled(timestamp: i64, value: &str, label: &str) -> TimeSeriesEntry<String, String> {
    TimeSeriesEntry::from((timestamp, value.to_string(), label.to_string()))
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// Adds `(timestamp, value)` pairs without labels or limits.
async fn fill<V: AsRef<str>>(t: &Ts, entries: impl IntoIterator<Item = (i64, V)>) {
    for (timestamp, value) in entries {
        t.insert(timestamp, value.as_ref()).await.unwrap();
    }
}

/// `1 → "10"`, `2 → "10"`, `3 → "30"`, `4 → "40"`: the series most of Redisson's tests start from.
async fn ten_ten_thirty_forty(t: &Ts) {
    fill(t, [(1, "10"), (2, "10"), (3, "30"), (4, "40")]).await;
}

fn int_reply(reply: &str) -> i64 {
    reply
        .trim_start_matches(':')
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("not an integer reply: {reply:?}"))
}

// ---- basic reads ----

#[tokio::test]
async fn redisson_order() {
    let t = ts(&unique("ts")).await;
    t.insert(4, "40").await.unwrap();
    t.insert(2, "20").label("label2").await.unwrap();
    t.insert(1, "10").ttl(Duration::from_secs(1)).await.unwrap();
    assert_eq!(
        t.range_entries(1..=5).await.unwrap(),
        [entry(1, "10"), labelled(2, "20", "label2"), entry(4, "40")]
    );
}

#[tokio::test]
async fn redisson_iterator() {
    let t = ts(&unique("ts")).await;
    let expected: Vec<String> = (0..19).map(|i| (i * 10).to_string()).collect();
    for (i, v) in expected.iter().enumerate() {
        t.insert(i as i64, v).await.unwrap();
    }
    let all: Vec<String> = t.iter_with(3).try_collect().await.unwrap();
    assert_eq!(all, expected);
}

#[tokio::test]
async fn redisson_range() {
    let t = ts(&unique("ts")).await;
    ten_ten_thirty_forty(&t).await;
    assert_eq!(
        t.range(1..=4).limit(2).await.unwrap(),
        strings(&["10", "10"])
    );
    assert_eq!(
        t.range(1..=4).await.unwrap(),
        strings(&["10", "10", "30", "40"])
    );

    let t2 = ts(&unique("ts")).await;
    t2.insert(1, "10").await.unwrap();
    t2.insert(2, "10")
        .ttl(Duration::from_secs(1))
        .await
        .unwrap();
    t2.insert(3, "30").await.unwrap();
    t2.insert(4, "40").await.unwrap();
    sleep(ms(1200)).await;
    assert_eq!(
        t2.range(1..=4).limit(2).await.unwrap(),
        strings(&["10", "30"])
    );
}

#[tokio::test]
async fn redisson_remove() {
    let t = ts(&unique("ts")).await;
    ten_ten_thirty_forty(&t).await;
    assert_eq!(t.remove_range(2..=3).await.unwrap(), 2);
    assert_eq!(t.len().await.unwrap(), 2);
    assert_eq!(t.range(1..=4).await.unwrap(), strings(&["10", "40"]));
    assert_eq!(t.range(1..=4).rev().await.unwrap(), strings(&["40", "10"]));
    assert!(t.remove(4).await.unwrap().is_some());
    assert!(t.remove(5).await.unwrap().is_none());
    assert_eq!(t.len().await.unwrap(), 1);
}

async fn four_with_labels(t: &Ts) {
    t.insert(1, "10").label("100").await.unwrap();
    t.insert(2, "20").await.unwrap();
    t.insert(3, "30")
        .label("300")
        .ttl(Duration::from_secs(2))
        .await
        .unwrap();
    t.insert(4, "40").await.unwrap();
}

#[tokio::test]
async fn redisson_get_and_remove_entry() {
    let t = ts(&unique("ts")).await;
    four_with_labels(&t).await;
    assert_eq!(
        t.remove_entry(1).await.unwrap(),
        Some(labelled(1, "10", "100"))
    );
    assert_eq!(t.remove_entry(2).await.unwrap(), Some(entry(2, "20")));
    assert_eq!(
        t.remove_entry(3).await.unwrap(),
        Some(labelled(3, "30", "300"))
    );
    assert_eq!(t.remove_entry(4).await.unwrap(), Some(entry(4, "40")));
}

#[tokio::test]
async fn redisson_get_and_remove() {
    let t = ts(&unique("ts")).await;
    four_with_labels(&t).await;
    assert_eq!(t.remove(1).await.unwrap().as_deref(), Some("10"));
    assert_eq!(t.remove(2).await.unwrap().as_deref(), Some("20"));
    assert_eq!(t.remove(3).await.unwrap().as_deref(), Some("30"));
    assert_eq!(t.len().await.unwrap(), 1);
}

#[tokio::test]
async fn redisson_basic() {
    let t = ts(&unique("ts")).await;
    ten_ten_thirty_forty(&t).await;
    assert_eq!(t.len().await.unwrap(), 4);
    assert_eq!(t.get(3).await.unwrap().as_deref(), Some("30"));
    assert_eq!(t.entry(2).await.unwrap(), Some(entry(2, "10")));

    assert_eq!(t.first().await.unwrap().as_deref(), Some("10"));
    assert_eq!(t.first_many(2).await.unwrap(), strings(&["10", "10"]));
    assert_eq!(t.last().await.unwrap().as_deref(), Some("40"));
    assert_eq!(t.last_many(2).await.unwrap(), strings(&["30", "40"]));

    assert_eq!(t.range(1..=3).await.unwrap(), strings(&["10", "10", "30"]));
    assert_eq!(
        t.range_entries(1..=3).await.unwrap(),
        [entry(1, "10"), entry(2, "10"), entry(3, "30")]
    );
    assert_eq!(
        t.range_entries(1..=3).rev().await.unwrap(),
        [entry(3, "30"), entry(2, "10"), entry(1, "10")]
    );
    assert_eq!(
        t.range(1..=3).rev().await.unwrap(),
        strings(&["30", "10", "10"])
    );
    assert_eq!(
        t.range(2..=10).rev().await.unwrap(),
        strings(&["40", "30", "10"])
    );
}

#[tokio::test]
async fn redisson_ttl_last() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(1, "10"), (2, "10"), (3, "30")]).await;
    t.insert(4, "40").ttl(Duration::from_secs(1)).await.unwrap();
    assert_eq!(t.len().await.unwrap(), 4);
    sleep(ms(1100)).await;
    assert_eq!(t.len().await.unwrap(), 3);
    assert_eq!(t.get(4).await.unwrap(), None);
    assert_eq!(t.first_timestamp().await.unwrap(), Some(1));
    assert_eq!(t.first().await.unwrap().as_deref(), Some("10"));
    assert_eq!(t.first_many(2).await.unwrap(), strings(&["10", "10"]));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(3));
    assert_eq!(t.last().await.unwrap().as_deref(), Some("30"));
    assert_eq!(t.last_many(2).await.unwrap(), strings(&["10", "30"]));
    assert_eq!(t.range(1..=3).await.unwrap(), strings(&["10", "10", "30"]));
    assert_eq!(
        t.range(1..=3).rev().await.unwrap(),
        strings(&["30", "10", "10"])
    );
}

#[tokio::test]
async fn redisson_ttl_first() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "10").ttl(Duration::from_secs(1)).await.unwrap();
    fill(&t, [(2, "10"), (3, "30"), (4, "40")]).await;
    assert_eq!(t.len().await.unwrap(), 4);
    sleep(ms(1100)).await;
    assert_eq!(t.len().await.unwrap(), 3);
    assert_eq!(t.get(1).await.unwrap(), None);
    assert_eq!(t.first_timestamp().await.unwrap(), Some(2));
    assert_eq!(t.first().await.unwrap().as_deref(), Some("10"));
    assert_eq!(t.first_many(2).await.unwrap(), strings(&["10", "30"]));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(4));
    assert_eq!(t.last().await.unwrap().as_deref(), Some("40"));
    assert_eq!(t.last_many(2).await.unwrap(), strings(&["30", "40"]));
    assert_eq!(t.range(1..=3).await.unwrap(), strings(&["10", "30"]));
    assert_eq!(t.range(1..=3).rev().await.unwrap(), strings(&["30", "10"]));
}

// ---- first, last and poll ----

#[tokio::test]
async fn redisson_poll_last_entries() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "10").await.unwrap();
    t.insert(2, "20").label("200").await.unwrap();
    t.insert(3, "30").await.unwrap();
    assert_eq!(
        t.pop_last_entries(2).await.unwrap(),
        [labelled(2, "20", "200"), entry(3, "30")]
    );
    assert_eq!(t.len().await.unwrap(), 1);
}

#[tokio::test]
async fn redisson_poll_first_entries() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "10").label("100").await.unwrap();
    fill(&t, [(2, "20"), (3, "30")]).await;
    assert_eq!(
        t.pop_first_entries(2).await.unwrap(),
        [labelled(1, "10", "100"), entry(2, "20")]
    );
    assert_eq!(t.len().await.unwrap(), 1);
}

#[tokio::test]
async fn redisson_poll() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(1, "10"), (2, "20"), (3, "30")]).await;
    assert_eq!(t.pop_first().await.unwrap().as_deref(), Some("10"));
    assert_eq!(t.len().await.unwrap(), 2);
    assert_eq!(t.pop_last().await.unwrap().as_deref(), Some("30"));
    assert_eq!(t.len().await.unwrap(), 1);
}

#[tokio::test]
async fn redisson_poll_list() {
    let t = ts(&unique("ts")).await;
    fill(&t, (1..=6).map(|i| (i, (i * 10).to_string()))).await;
    assert_eq!(t.pop_first_many(2).await.unwrap(), strings(&["10", "20"]));
    assert_eq!(t.len().await.unwrap(), 4);
    assert_eq!(t.pop_last_many(2).await.unwrap(), strings(&["50", "60"]));
    assert_eq!(t.len().await.unwrap(), 2);
}

#[tokio::test]
async fn redisson_poll_first_entry() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "10").label("100").await.unwrap();
    fill(&t, [(2, "20"), (3, "30")]).await;
    assert_eq!(
        t.pop_first_entry().await.unwrap(),
        Some(labelled(1, "10", "100"))
    );
    assert_eq!(t.len().await.unwrap(), 2);
    assert_eq!(t.first_entry().await.unwrap(), Some(entry(2, "20")));
}

#[tokio::test]
async fn redisson_poll_last_entry() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "10").label("100").await.unwrap();
    fill(&t, [(2, "20"), (3, "30")]).await;
    assert_eq!(t.pop_last_entry().await.unwrap(), Some(entry(3, "30")));
    assert_eq!(t.len().await.unwrap(), 2);
    assert_eq!(t.last_entry().await.unwrap(), Some(entry(2, "20")));
}

#[tokio::test]
async fn redisson_last_entries() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "10").await.unwrap();
    t.insert(2, "20").label("200").await.unwrap();
    t.insert(3, "30").await.unwrap();
    assert_eq!(
        t.last_entries(2).await.unwrap(),
        [labelled(2, "20", "200"), entry(3, "30")]
    );
    assert_eq!(t.len().await.unwrap(), 3);
}

#[tokio::test]
async fn redisson_first_entries() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "10").label("100").await.unwrap();
    fill(&t, [(2, "20"), (3, "30")]).await;
    assert_eq!(
        t.first_entries(2).await.unwrap(),
        [labelled(1, "10", "100"), entry(2, "20")]
    );
    assert_eq!(t.len().await.unwrap(), 3);
}

#[tokio::test]
async fn redisson_backfilled_order() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(100, "A"), (50, "B"), (200, "C")]).await;
    assert_eq!(t.first_timestamp().await.unwrap(), Some(50));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(200));
    assert_eq!(t.first().await.unwrap().as_deref(), Some("B"));
    assert_eq!(t.last().await.unwrap().as_deref(), Some("C"));
    assert_eq!(t.first_many(2).await.unwrap(), strings(&["B", "A"]));
    assert_eq!(t.last_many(2).await.unwrap(), strings(&["A", "C"]));
    assert_eq!(t.first_entry().await.unwrap(), Some(entry(50, "B")));
    assert_eq!(t.last_entry().await.unwrap(), Some(entry(200, "C")));
}

async fn five_to_one(t: &Ts) {
    fill(t, [(5, "e"), (4, "d"), (3, "c"), (2, "b"), (1, "a")]).await;
}

#[tokio::test]
async fn redisson_reversed_insertion_order() {
    let t = ts(&unique("ts")).await;
    five_to_one(&t).await;
    assert_eq!(t.first_timestamp().await.unwrap(), Some(1));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(5));
    assert_eq!(t.first_many(3).await.unwrap(), strings(&["a", "b", "c"]));
    assert_eq!(t.last_many(3).await.unwrap(), strings(&["c", "d", "e"]));
    assert_eq!(
        t.first_entries(2).await.unwrap(),
        [entry(1, "a"), entry(2, "b")]
    );
    assert_eq!(
        t.last_entries(2).await.unwrap(),
        [entry(4, "d"), entry(5, "e")]
    );
}

#[tokio::test]
async fn redisson_poll_reversed_insertion_order() {
    let t = ts(&unique("ts")).await;
    five_to_one(&t).await;
    assert_eq!(t.pop_first().await.unwrap().as_deref(), Some("a"));
    assert_eq!(t.pop_last().await.unwrap().as_deref(), Some("e"));
    assert_eq!(t.pop_first_many(2).await.unwrap(), strings(&["b", "c"]));
    assert_eq!(t.len().await.unwrap(), 1);
}

#[tokio::test]
async fn redisson_ttl_backfilled_order() {
    let t = ts(&unique("ts")).await;
    t.insert(300, "keep-late").await.unwrap();
    t.insert(100, "expires")
        .ttl(Duration::from_secs(1))
        .await
        .unwrap();
    t.insert(200, "keep-mid").await.unwrap();
    assert_eq!(t.first_timestamp().await.unwrap(), Some(100));
    sleep(ms(1100)).await;
    assert_eq!(t.len().await.unwrap(), 2);
    assert_eq!(t.first_timestamp().await.unwrap(), Some(200));
    assert_eq!(t.first().await.unwrap().as_deref(), Some("keep-mid"));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(300));
    assert_eq!(t.last().await.unwrap().as_deref(), Some("keep-late"));
}

#[tokio::test]
async fn redisson_duplicate_timestamps_at_batch_boundary() {
    let t = ts(&unique("ts")).await;
    for i in 0..15 {
        t.insert(i, &format!("expired{i}"))
            .ttl(ms(300))
            .await
            .unwrap();
    }
    sleep(ms(500)).await;
    fill(&t, (0..20).map(|i| (7000, format!("dup{i}")))).await;
    fill(&t, (0..20).map(|i| (8000 + i, format!("tail{i}")))).await;
    assert_eq!(t.len().await.unwrap(), 40);
    assert_eq!(t.first_timestamp().await.unwrap(), Some(7000));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(8019));
    let first = t.first_many(20).await.unwrap();
    assert_eq!(first.len(), 20);
    assert!(first.iter().all(|v| v.starts_with("dup")), "{first:?}");
}

#[tokio::test]
async fn redisson_head_tail_on_empty_and_fully_expired() {
    let t = ts(&unique("ts")).await;
    assert_eq!(t.first().await.unwrap(), None);
    assert_eq!(t.last().await.unwrap(), None);
    assert_eq!(t.first_timestamp().await.unwrap(), None);
    assert_eq!(t.first_entry().await.unwrap(), None);
    assert_eq!(t.pop_first().await.unwrap(), None);
    t.insert(1, "a").ttl(ms(800)).await.unwrap();
    t.insert(2, "b").ttl(ms(800)).await.unwrap();
    sleep(ms(1000)).await;
    assert_eq!(t.first().await.unwrap(), None);
    assert_eq!(t.first_timestamp().await.unwrap(), None);
    assert!(t.first_many(5).await.unwrap().is_empty());
    assert_eq!(t.pop_first().await.unwrap(), None);
}

// Negative counts do not exist for a `usize`.
#[tokio::test]
async fn redisson_zero_and_negative_count() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(1, "a"), (2, "b"), (3, "c")]).await;
    assert!(t.first_many(0).await.unwrap().is_empty());
    assert!(t.last_many(0).await.unwrap().is_empty());
    assert!(t.first_entries(0).await.unwrap().is_empty());
    assert!(t.last_entries(0).await.unwrap().is_empty());
    assert!(t.pop_first_many(0).await.unwrap().is_empty());
    assert!(t.pop_last_many(0).await.unwrap().is_empty());
    assert_eq!(t.len().await.unwrap(), 3);
    assert_eq!(t.first_many(10).await.unwrap(), strings(&["a", "b", "c"]));
    assert_eq!(t.last_many(10).await.unwrap(), strings(&["a", "b", "c"]));
    assert_eq!(t.len().await.unwrap(), 3);
}

#[tokio::test]
async fn redisson_large_expired_backlog() {
    let t = ts(&unique("ts")).await;
    for i in 0..200 {
        t.insert(i, &format!("expired{i}"))
            .ttl(ms(300))
            .await
            .unwrap();
    }
    sleep(ms(500)).await;
    fill(&t, [(9000, "z"), (8000, "y"), (8500, "x")]).await;
    assert_eq!(t.len().await.unwrap(), 3);
    assert_eq!(t.first().await.unwrap().as_deref(), Some("y"));
    assert_eq!(t.last().await.unwrap().as_deref(), Some("z"));
    assert_eq!(t.first_many(3).await.unwrap(), strings(&["y", "x", "z"]));
    assert_eq!(t.last_many(2).await.unwrap(), strings(&["x", "z"]));
    assert_eq!(t.first_timestamp().await.unwrap(), Some(8000));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(9000));
    assert_eq!(
        t.first_entries(3).await.unwrap(),
        [entry(8000, "y"), entry(8500, "x"), entry(9000, "z")]
    );
}

// ---- try_insert and set ----

#[tokio::test]
async fn redisson_add_or_replace_collapses_duplicates() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(5, "x"), (5, "y"), (5, "z")]).await;
    assert_eq!(t.len().await.unwrap(), 3);
    assert!(!t.set(5, "last").await.unwrap());
    assert_eq!(t.len().await.unwrap(), 1);
    assert_eq!(t.get(5).await.unwrap().as_deref(), Some("last"));
}

#[tokio::test]
async fn redisson_add_if_absent_and_add_or_replace_in_sequence() {
    let t = ts(&unique("ts")).await;
    assert!(t.try_insert(1, "a").await.unwrap());
    assert!(t.try_insert(2, "b").await.unwrap());
    assert!(t.try_insert(3, "c").await.unwrap());
    assert!(!t.try_insert(2, "ignored").await.unwrap());
    assert!(t.try_insert(4, "d").await.unwrap());
    assert_eq!(t.get(2).await.unwrap().as_deref(), Some("b"));
    assert!(!t.set(2, "replaced").await.unwrap());
    assert!(t.set(5, "new").await.unwrap());
    assert_eq!(t.get(2).await.unwrap().as_deref(), Some("replaced"));
    assert_eq!(t.len().await.unwrap(), 5);
}

#[tokio::test]
async fn redisson_add_args_label_and_time_to_live() {
    let t = ts(&unique("ts")).await;
    t.set(1, "a").label("lab1").await.unwrap();
    t.set(2, "b").await.unwrap();
    t.set(3, "c").label("lab3").ttl(ms(400)).await.unwrap();
    assert_eq!(
        t.first_entries(3).await.unwrap(),
        [
            labelled(1, "a", "lab1"),
            entry(2, "b"),
            labelled(3, "c", "lab3")
        ]
    );
    sleep(ms(600)).await;
    assert_eq!(t.len().await.unwrap(), 2);
}

#[tokio::test]
async fn redisson_expired_duplicate_does_not_mask_live_sample() {
    let t = ts(&unique("ts")).await;
    t.insert(5, "old").ttl(ms(300)).await.unwrap();
    t.insert(5, "new").await.unwrap();
    sleep(ms(500)).await;
    assert_eq!(t.len().await.unwrap(), 1);
    assert_eq!(t.get(5).await.unwrap().as_deref(), Some("new"));
    assert_eq!(t.entry(5).await.unwrap(), Some(entry(5, "new")));
    assert_eq!(t.remove(5).await.unwrap().as_deref(), Some("new"));
    assert_eq!(t.get(5).await.unwrap(), None);
}

// ---- duplicates and labels at one timestamp ----

#[tokio::test]
async fn redisson_same_value_at_different_timestamps() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(1, "temp42"), (2, "temp42"), (3, "temp42")]).await;
    assert_eq!(t.len().await.unwrap(), 3);
    assert_eq!(
        t.range_entries(1..=3).await.unwrap(),
        [entry(1, "temp42"), entry(2, "temp42"), entry(3, "temp42")]
    );
}

#[tokio::test]
async fn redisson_duplicate_order_across_add_apis() {
    let t = ts(&unique("ts")).await;
    t.try_insert(9, "a").await.unwrap();
    fill(&t, [(9, "b"), (9, "c")]).await;
    assert_eq!(t.range(9..=9).await.unwrap(), strings(&["a", "b", "c"]));
    assert_eq!(t.get(9).await.unwrap().as_deref(), Some("a"));
}

#[tokio::test]
async fn redisson_mixed_labels_at_same_timestamp() {
    let t = ts(&unique("ts")).await;
    t.insert(5, "v").label("label").await.unwrap();
    fill(&t, [(5, "v"), (5, "v")]).await;
    assert_eq!(t.len().await.unwrap(), 3);
    assert_eq!(t.range(5..=5).await.unwrap(), strings(&["v", "v", "v"]));
}

#[tokio::test]
async fn redisson_mixed_labels_keep_insertion_order() {
    let t = ts(&unique("ts")).await;
    t.insert(5, "a").label("label").await.unwrap();
    fill(&t, [(5, "b"), (5, "c")]).await;
    assert_eq!(t.range(5..=5).await.unwrap(), strings(&["a", "b", "c"]));
    assert_eq!(t.get(5).await.unwrap().as_deref(), Some("a"));
    assert_eq!(
        t.range_entries(5..=5).await.unwrap(),
        [labelled(5, "a", "label"), entry(5, "b"), entry(5, "c")]
    );
}

#[tokio::test]
async fn redisson_mixed_labels_do_not_clobber_time_to_live() {
    let t = ts(&unique("ts")).await;
    t.insert(5, "keep").await.unwrap();
    t.insert(5, "keep").label("label").await.unwrap();
    t.insert(5, "keep").ttl(ms(400)).await.unwrap();
    assert_eq!(t.len().await.unwrap(), 3);
    sleep(ms(600)).await;
    assert_eq!(t.len().await.unwrap(), 2);
}

#[tokio::test]
async fn redisson_negative_and_zero_timestamps() {
    let t = ts(&unique("ts")).await;
    fill(
        &t,
        [
            (-5, "same"),
            (-5, "same"),
            (-5, "same"),
            (0, "same"),
            (0, "same"),
        ],
    )
    .await;
    assert_eq!(t.len().await.unwrap(), 5);
    assert_eq!(
        t.range(-5..=-5).await.unwrap(),
        strings(&["same", "same", "same"])
    );
    assert_eq!(t.range(0..=0).await.unwrap(), strings(&["same", "same"]));
    assert_eq!(t.first_timestamp().await.unwrap(), Some(-5));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(0));
}

#[tokio::test]
async fn redisson_large_timestamps() {
    let t = ts(&unique("ts")).await;
    let (w, v) = (100_000_000_000_000_000i64, 1_000_000_000_000_000_000i64);
    fill(&t, [(w, "w"), (v, "v")]).await;
    assert_eq!(t.first_timestamp().await.unwrap(), Some(w));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(v));
    assert_eq!(
        t.first_entries(2).await.unwrap(),
        [entry(w, "w"), entry(v, "v")]
    );
    assert_eq!(
        t.range_entries(0..=i64::MAX).await.unwrap(),
        [entry(w, "w"), entry(v, "v")]
    );
}

#[tokio::test]
async fn redisson_range_limit_across_duplicate_timestamps() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "expired").ttl(ms(300)).await.unwrap();
    fill(&t, (0..5).map(|i| (2, format!("dup{i}")))).await;
    sleep(ms(500)).await;
    assert_eq!(t.len().await.unwrap(), 5);
    let dups = |n: usize| -> Vec<String> { (0..n).map(|i| format!("dup{i}")).collect() };
    assert_eq!(t.range(1..=2).limit(1).await.unwrap(), dups(1));
    assert_eq!(t.range(1..=2).limit(3).await.unwrap(), dups(3));
    assert_eq!(t.range(1..=2).limit(5).await.unwrap(), dups(5));
    assert_eq!(t.range(1..=2).limit(9).await.unwrap(), dups(5));
    assert_eq!(
        t.range(1..=2).rev().limit(3).await.unwrap(),
        strings(&["dup4", "dup3", "dup2"])
    );
    assert_eq!(
        t.range_entries(1..=2).limit(3).await.unwrap(),
        [entry(2, "dup0"), entry(2, "dup1"), entry(2, "dup2")]
    );
}

// ---- get_all, remove_all ----

// Redisson's `testGetAllAndRemoveAll`; a shorter version is in `tests/time_series.rs`.
#[tokio::test]
async fn redisson_get_all_and_remove_all_with_labels() {
    let t = ts(&unique("ts")).await;
    t.insert(5, "a").label("L1").await.unwrap();
    t.insert(5, "b").await.unwrap();
    t.insert(5, "c").label("L3").await.unwrap();
    t.insert(6, "other").await.unwrap();
    assert_eq!(t.get_all(5).await.unwrap(), strings(&["a", "b", "c"]));
    assert_eq!(t.get(5).await.unwrap().as_deref(), Some("a"));
    assert_eq!(
        t.get_all_entries(5).await.unwrap(),
        [
            labelled(5, "a", "L1"),
            entry(5, "b"),
            labelled(5, "c", "L3")
        ]
    );
    assert!(t.get_all(99).await.unwrap().is_empty());
    assert!(t.get_all_entries(99).await.unwrap().is_empty());
    assert_eq!(t.remove_all(5).await.unwrap().len(), 3);
    assert!(t.get_all(5).await.unwrap().is_empty());
    assert_eq!(t.get_all(6).await.unwrap(), strings(&["other"]));
    assert_eq!(t.len().await.unwrap(), 1);
    assert!(t.remove_all(99).await.unwrap().is_empty());
}

#[tokio::test]
async fn redisson_get_and_remove_all() {
    let t = ts(&unique("ts")).await;
    t.insert(5, "a").label("L1").await.unwrap();
    t.insert(5, "b").await.unwrap();
    assert_eq!(
        t.remove_all_entries(5).await.unwrap(),
        [labelled(5, "a", "L1"), entry(5, "b")]
    );
    assert_eq!(t.len().await.unwrap(), 0);
    fill(&t, [(7, "x"), (7, "y")]).await;
    assert_eq!(t.remove_all(7).await.unwrap(), strings(&["x", "y"]));
    assert!(t.get_all(7).await.unwrap().is_empty());
    assert!(t.remove_all(99).await.unwrap().is_empty());
}

#[tokio::test]
async fn redisson_plural_accessors_skip_expired() {
    let t = ts(&unique("ts")).await;
    t.insert(5, "gone1").ttl(ms(300)).await.unwrap();
    t.insert(5, "keep1").await.unwrap();
    t.insert(5, "gone2").ttl(ms(300)).await.unwrap();
    t.insert(5, "keep2").await.unwrap();
    sleep(ms(500)).await;
    assert_eq!(t.get_all(5).await.unwrap(), strings(&["keep1", "keep2"]));
    assert_eq!(
        t.get_all_entries(5).await.unwrap(),
        [entry(5, "keep1"), entry(5, "keep2")]
    );
    assert_eq!(t.remove_all(5).await.unwrap().len(), 2);
    assert_eq!(t.len().await.unwrap(), 0);
}

#[tokio::test]
async fn redisson_singular_and_plural_together() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(5, "a"), (5, "b"), (5, "c")]).await;
    assert!(t.remove(5).await.unwrap().is_some());
    assert_eq!(t.get_all(5).await.unwrap(), strings(&["b", "c"]));
    assert_eq!(t.remove(5).await.unwrap().as_deref(), Some("b"));
    assert_eq!(t.get_all(5).await.unwrap(), strings(&["c"]));
    assert_eq!(t.remove_all(5).await.unwrap().len(), 1);
    assert_eq!(t.len().await.unwrap(), 0);
}

#[tokio::test]
async fn redisson_duplicate_order_survives_removal() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(5, "a"), (5, "b"), (5, "c")]).await;
    assert_eq!(t.remove_all(5).await.unwrap().len(), 3);
    fill(&t, [(5, "d"), (5, "e")]).await;
    assert_eq!(t.range(5..=5).await.unwrap(), strings(&["d", "e"]));
    assert_eq!(t.get(5).await.unwrap().as_deref(), Some("d"));
}

// ---- retention ----

#[tokio::test]
async fn redisson_retention() {
    let t = ts(&unique("ts")).await;
    for stamp in (1000..=1150).step_by(50) {
        t.set(stamp, &format!("v{stamp}"))
            .retention(ms(100))
            .await
            .unwrap();
    }
    assert_eq!(
        t.range(0..=10_000).await.unwrap(),
        strings(&["v1050", "v1100", "v1150"])
    );
    assert_eq!(t.first_timestamp().await.unwrap(), Some(1050));
    assert_eq!(t.len().await.unwrap(), 3);
}

#[tokio::test]
async fn redisson_retention_measured_against_highest_timestamp() {
    let t = ts(&unique("ts")).await;
    assert!(t.set(5000, "newest").retention(ms(100)).await.unwrap());
    assert!(!t.set(4000, "way-behind").retention(ms(100)).await.unwrap());
    assert!(t.set(4950, "just-inside").retention(ms(100)).await.unwrap());
    assert_eq!(
        t.range(0..=10_000).await.unwrap(),
        strings(&["just-inside", "newest"])
    );
    assert_eq!(t.len().await.unwrap(), 2);
}

#[tokio::test]
async fn redisson_retention_is_independent_of_time_to_live() {
    let t = ts(&unique("ts")).await;
    let retention = Duration::from_secs(60);
    t.set(5000, "kept").retention(retention).await.unwrap();
    t.set(5050, "expires")
        .retention(retention)
        .ttl(ms(300))
        .await
        .unwrap();
    assert_eq!(t.len().await.unwrap(), 2);
    sleep(ms(500)).await;
    assert_eq!(t.range(0..=10_000).await.unwrap(), strings(&["kept"]));
}

#[tokio::test]
async fn redisson_no_retention_keeps_everything() {
    let t = ts(&unique("ts")).await;
    t.set(1, "old").await.unwrap();
    t.set(1_000_000, "new").await.unwrap();
    assert_eq!(t.len().await.unwrap(), 2);
    assert_eq!(
        t.range(0..=10_000_000).await.unwrap(),
        strings(&["old", "new"])
    );
}

#[tokio::test]
async fn redisson_retention_rejects_instead_of_reporting() {
    let t = ts(&unique("ts")).await;
    t.set(10_000, "newest").await.unwrap();
    let retention = Duration::from_secs(1);
    assert!(!t
        .try_insert(1000, "old")
        .retention(retention)
        .await
        .unwrap());
    assert_eq!(t.get(1000).await.unwrap(), None);
    assert!(!t.set(1000, "old").retention(retention).await.unwrap());
    assert_eq!(t.len().await.unwrap(), 1);
    let mut created = 0;
    for stamp in [1000, 9000, 10_500] {
        if t.set(stamp, &format!("v{stamp}"))
            .retention(Duration::from_secs(2))
            .await
            .unwrap()
        {
            created += 1;
        }
    }
    assert_eq!(created, 2);
    assert_eq!(t.len().await.unwrap(), 3);
    assert!(t.get_all(1000).await.unwrap().is_empty());
}

#[tokio::test]
async fn redisson_retention_anchors_on_a_live_entry() {
    let t = ts(&unique("ts")).await;
    t.set(1000, "live-a").await.unwrap();
    t.set(1100, "live-b").await.unwrap();
    t.set(9000, "doomed").ttl(ms(1)).await.unwrap();
    sleep(ms(50)).await;
    t.set(1150, "live-c").retention(ms(100)).await.unwrap();
    assert_eq!(
        t.range(0..=100_000).await.unwrap(),
        strings(&["live-b", "live-c"])
    );
}

// `Duration::MAX` is the length that does not fit in `i64` milliseconds.
#[tokio::test]
async fn redisson_retention_of_an_unrepresentable_length() {
    let t = ts(&unique("ts")).await;
    t.set(1, "old").await.unwrap();
    t.set(1_000_000, "new")
        .retention(Duration::from_secs(i64::MAX as u64))
        .await
        .unwrap();
    t.set(2_000_000, "newer")
        .retention(Duration::MAX)
        .await
        .unwrap();
    assert_eq!(
        t.range(0..=10_000_000).await.unwrap(),
        strings(&["old", "new", "newer"])
    );
}

#[tokio::test]
async fn redisson_each_call_applies_its_own_retention() {
    let t = ts(&unique("ts")).await;
    t.set(1000, "a").retention(ms(300)).await.unwrap();
    t.set(1100, "b")
        .retention(Duration::from_nanos(999_999))
        .await
        .unwrap();
    assert_eq!(t.range(0..=10_000).await.unwrap(), strings(&["a", "b"]));
    t.set(1200, "c").retention(ms(100)).await.unwrap();
    assert_eq!(t.range(0..=10_000).await.unwrap(), strings(&["b", "c"]));
    t.set(1500, "d").retention(ms(300)).await.unwrap();
    assert_eq!(t.range(0..=10_000).await.unwrap(), strings(&["c", "d"]));
}

// ---- label filters ----

#[tokio::test]
async fn redisson_range_by_label() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "a1").label("cpu").await.unwrap();
    t.insert(2, "b1").label("mem").await.unwrap();
    t.insert(3, "a2").label("cpu").await.unwrap();
    t.insert(4, "plain").await.unwrap();
    t.insert(5, "b2").label("mem").await.unwrap();
    assert_eq!(
        t.range(0..=10).label("cpu").await.unwrap(),
        strings(&["a1", "a2"])
    );
    assert_eq!(
        t.range(0..=10).label("mem").await.unwrap(),
        strings(&["b1", "b2"])
    );
    assert!(t.range(0..=10).label("nope").await.unwrap().is_empty());
    assert_eq!(
        t.range(0..=10).rev().label("cpu").await.unwrap(),
        strings(&["a2", "a1"])
    );
    assert_eq!(
        t.range(3..=10).label("cpu").await.unwrap(),
        strings(&["a2"])
    );
    assert_eq!(
        t.range(0..=10).await.unwrap(),
        strings(&["a1", "b1", "a2", "plain", "b2"])
    );
}

#[tokio::test]
async fn redisson_range_by_label_selects_unlabelled_with_null() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "labelled").label("cpu").await.unwrap();
    t.insert(2, "plain").await.unwrap();
    assert_eq!(
        t.range(0..=10).unlabelled().await.unwrap(),
        strings(&["plain"])
    );
    assert_eq!(
        t.range_entries(0..=10).unlabelled().await.unwrap(),
        [entry(2, "plain")]
    );
}

#[tokio::test]
async fn redisson_entry_range_by_label() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "a1").label("cpu").await.unwrap();
    t.insert(2, "b1").label("mem").await.unwrap();
    t.insert(3, "a2").label("cpu").await.unwrap();
    assert_eq!(
        t.range_entries(0..=10).label("cpu").await.unwrap(),
        [labelled(1, "a1", "cpu"), labelled(3, "a2", "cpu")]
    );
    assert_eq!(
        t.range_entries(0..=10).rev().label("cpu").await.unwrap(),
        [labelled(3, "a2", "cpu"), labelled(1, "a1", "cpu")]
    );
}

#[tokio::test]
async fn redisson_range_by_label_with_limit() {
    let t = ts(&unique("ts")).await;
    for i in 1..=40 {
        let label = if i % 10 == 0 { "keep" } else { "drop" };
        t.insert(i, &format!("v{i}")).label(label).await.unwrap();
    }
    assert_eq!(
        t.range(0..=100).label("keep").limit(10).await.unwrap(),
        strings(&["v10", "v20", "v30", "v40"])
    );
    assert_eq!(
        t.range(0..=100).label("keep").limit(2).await.unwrap(),
        strings(&["v10", "v20"])
    );
    assert_eq!(
        t.range(0..=100).label("keep").limit(1).await.unwrap(),
        strings(&["v10"])
    );
    assert_eq!(
        t.range(0..=100).rev().label("keep").limit(2).await.unwrap(),
        strings(&["v40", "v30"])
    );
    assert_eq!(
        t.range_entries(0..=100)
            .label("keep")
            .limit(2)
            .await
            .unwrap(),
        [labelled(10, "v10", "keep"), labelled(20, "v20", "keep")]
    );
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

#[tokio::test]
async fn redisson_labels_across_pages() {
    let t = ts(&unique("ts")).await;
    let entries: Vec<_> = (1..=1300)
        .map(|i| labelled(i, &format!("v{i}"), &format!("L{}", i % 7)))
        .collect();
    t.extend(entries).await.unwrap();
    assert_eq!(
        sorted(t.labels(..).await.unwrap()),
        strings(&["L0", "L1", "L2", "L3", "L4", "L5", "L6"])
    );
}

#[tokio::test]
async fn redisson_label_filter_ignores_expired_entries() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "live").label("cpu").await.unwrap();
    t.insert(2, "dying")
        .label("gone")
        .ttl(ms(300))
        .await
        .unwrap();
    assert_eq!(
        t.range(0..=10).label("cpu").await.unwrap(),
        strings(&["live"])
    );
    assert_eq!(
        sorted(t.labels(..).await.unwrap()),
        strings(&["cpu", "gone"])
    );
    sleep(ms(500)).await;
    assert!(t.range(0..=10).label("gone").await.unwrap().is_empty());
    assert_eq!(t.labels(..).await.unwrap(), strings(&["cpu"]));
}

// A negative limit is not a `usize`; the nearest is `0`, which returns nothing as Redisson's `-1` does.
#[tokio::test]
async fn redisson_range_by_label_with_negative_limit() {
    let t = ts(&unique("ts")).await;
    for i in 1..=5 {
        t.insert(i, &format!("v{i}")).label("cpu").await.unwrap();
    }
    assert!(t
        .range(0..=100)
        .label("cpu")
        .limit(0)
        .await
        .unwrap()
        .is_empty());
    assert!(t.range(0..=100).limit(0).await.unwrap().is_empty());
    assert!(t.range_entries(0..=100).limit(0).await.unwrap().is_empty());
    assert!(t
        .range_entries(0..=100)
        .rev()
        .label("cpu")
        .limit(0)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn redisson_timestamps_at_the_edge_of_the_long_range() {
    let t = ts(&unique("ts")).await;
    t.insert(i64::MAX, "max").label("cpu").await.unwrap();
    t.insert(i64::MIN, "min").label("cpu").await.unwrap();
    assert_eq!(t.first_timestamp().await.unwrap(), Some(i64::MIN));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(i64::MAX));
    assert_eq!(
        t.range_entries(i64::MIN..=i64::MAX).await.unwrap(),
        [
            labelled(i64::MIN, "min", "cpu"),
            labelled(i64::MAX, "max", "cpu")
        ]
    );
    assert_eq!(
        t.range(i64::MIN..=i64::MAX).label("cpu").await.unwrap(),
        strings(&["min", "max"])
    );
}

#[tokio::test]
async fn redisson_label_filter_under_another_codec() {
    let t = numeric(&unique("ts")).await;
    t.insert(1, "a1").label("cpu").await.unwrap();
    t.insert(2, "b1").label("mem").await.unwrap();
    t.insert(3, "plain").await.unwrap();
    t.insert(4, "e1").label("").await.unwrap();
    assert_eq!(
        t.range(0..=10).label("cpu").await.unwrap(),
        strings(&["a1"])
    );
    assert_eq!(t.range(0..=10).label("").await.unwrap(), strings(&["e1"]));
    assert_eq!(
        t.range(0..=10).unlabelled().await.unwrap(),
        strings(&["plain"])
    );
    assert_eq!(
        sorted(t.labels(..).await.unwrap()),
        strings(&["", "cpu", "mem"])
    );
    assert_eq!(t.remove_range(0..=10).label("").await.unwrap(), 1);
    assert_eq!(
        t.range(0..=10).await.unwrap(),
        strings(&["a1", "b1", "plain"])
    );
}

#[tokio::test]
async fn redisson_label_that_looks_like_the_absent_marker() {
    let t = numeric(&unique("ts")).await;
    t.insert(1, "zero").label("0").await.unwrap();
    t.insert(2, "plain").await.unwrap();
    assert_eq!(
        t.range(0..=10).label("0").await.unwrap(),
        strings(&["zero"])
    );
    assert_eq!(
        t.range(0..=10).unlabelled().await.unwrap(),
        strings(&["plain"])
    );
    assert_eq!(t.labels(..).await.unwrap(), strings(&["0"]));
}

#[tokio::test]
async fn redisson_entry_range_reversed_by_label_with_limit() {
    let t = ts(&unique("ts")).await;
    for i in 1..=20 {
        let label = if i % 5 == 0 { "keep" } else { "drop" };
        t.insert(i, &format!("v{i}")).label(label).await.unwrap();
    }
    assert_eq!(
        t.range_entries(0..=100)
            .rev()
            .label("keep")
            .limit(2)
            .await
            .unwrap(),
        [labelled(20, "v20", "keep"), labelled(15, "v15", "keep")]
    );
    assert_eq!(
        t.range_entries(0..=100)
            .rev()
            .label("keep")
            .await
            .unwrap()
            .len(),
        4
    );
}

#[tokio::test]
async fn redisson_remove_range_by_label_skips_expired_matches() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "live").label("cpu").await.unwrap();
    t.insert(2, "dying")
        .label("cpu")
        .ttl(ms(300))
        .await
        .unwrap();
    sleep(ms(500)).await;
    assert_eq!(t.remove_range(0..=10).label("cpu").await.unwrap(), 1);
    assert!(t.range(0..=10).await.unwrap().is_empty());
}

/// Writes a member in the layout of Redisson before 4.x: marker 3 carries the label raw, marker 2 none.
async fn add_legacy(name: &str, timestamp: &str, id: &str, value: &str, marker: &str, label: &str) {
    let script = "local val = struct.pack('BBc0Lc0Lc0', ARGV[4], string.len(ARGV[2]), ARGV[2], \
                  string.len(ARGV[3]), ARGV[3], string.len(ARGV[5]), ARGV[5]); \
                  redis.call('zadd', KEYS[1], ARGV[1], val); \
                  redis.call('zadd', KEYS[2], '4102444800000', val); return 1;";
    let ttl = format!("redissun__ts_ttl:{{{name}}}");
    raw_command(&[
        "EVAL", script, "2", name, &ttl, timestamp, id, value, marker, label,
    ])
    .await;
}

#[tokio::test]
async fn redisson_label_filter_reads_entries_written_by_an_older_version() {
    let name = unique("ts-legacy");
    let t = numeric(&name).await;
    t.insert(1, "current").label("cpu").await.unwrap();
    add_legacy(&name, "2", "old-id-a", "legacy-labelled", "3", "cpu").await;
    add_legacy(&name, "3", "old-id-b", "legacy-plain", "2", "").await;
    assert_eq!(
        t.range(0..=10).await.unwrap(),
        strings(&["current", "legacy-labelled", "legacy-plain"])
    );
    assert_eq!(
        t.range(0..=10).label("cpu").await.unwrap(),
        strings(&["current", "legacy-labelled"])
    );
    assert_eq!(
        t.range(0..=10).unlabelled().await.unwrap(),
        strings(&["legacy-plain"])
    );
    assert_eq!(t.labels(..).await.unwrap(), strings(&["cpu"]));
    assert_eq!(
        t.range_entries(0..=10).label("cpu").await.unwrap(),
        [
            labelled(1, "current", "cpu"),
            labelled(2, "legacy-labelled", "cpu")
        ]
    );
    assert_eq!(t.remove_range(0..=10).label("cpu").await.unwrap(), 2);
}

#[tokio::test]
async fn redisson_limit_larger_than_the_window() {
    let t = ts(&unique("ts")).await;
    let entries: Vec<_> = (1..=2000)
        .map(|i| labelled(i, &format!("v{i}"), "cpu"))
        .collect();
    t.extend(entries).await.unwrap();
    let max = i32::MAX as usize;
    assert_eq!(
        t.range(5..=6).limit(max).await.unwrap(),
        strings(&["v5", "v6"])
    );
    assert_eq!(
        t.range(5..=6).label("cpu").limit(max).await.unwrap(),
        strings(&["v5", "v6"])
    );
    assert_eq!(t.range_entries(5..=6).limit(max).await.unwrap().len(), 2);
    assert_eq!(
        t.range(5..=6).rev().limit(max).await.unwrap(),
        strings(&["v6", "v5"])
    );
}

// ---- older layouts and indexes that disagree ----

// `copy`, `copyAndReplace` and `renamenx` are not ported (as on every redissun object), so
// `testCopyOntoANameWhoseCounterSurvived`, `testCopyLeavesTheDestinationAloneWhenItFails` and
// `testRenamenxOfACollectionWrittenByAnOlderVersion` are not either.

#[tokio::test]
async fn redisson_head_and_tail_agree_with_the_other_reads_when_the_indexes_disagree() {
    let name = unique("ts");
    let t = numeric(&name).await;
    for i in 1..=10 {
        t.insert(i, &format!("gone{i}")).ttl(ms(1)).await.unwrap();
    }
    t.insert(100, "live").await.unwrap();
    let ttl = format!("redissun__ts_ttl:{{{name}}}");
    raw_command(&[
        "EVAL",
        "local m = redis.call('zrangebyscore', KEYS[1], 100, 100)[1]; \
         redis.call('zrem', KEYS[2], m); \
         redis.call('zadd', KEYS[2], '4102444800000', 'orphan'); return 1;",
        "2",
        &name,
        &ttl,
    ])
    .await;
    sleep(ms(20)).await;
    assert_eq!(t.range(0..=1000).await.unwrap(), strings(&["live"]));
    assert_eq!(t.first().await.unwrap().as_deref(), Some("live"));
    assert_eq!(t.last().await.unwrap().as_deref(), Some("live"));
    assert_eq!(t.first_timestamp().await.unwrap(), Some(100));
    assert_eq!(t.last_timestamp().await.unwrap(), Some(100));
    assert_eq!(t.first_entry().await.unwrap(), Some(entry(100, "live")));
    assert_eq!(t.first_many(5).await.unwrap(), strings(&["live"]));
}

// ---- aggregate ----

fn bucket_ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn starts(buckets: &[redissun::time_series::TimeSeriesBucket]) -> Vec<i64> {
    buckets.iter().map(|b| b.timestamp).collect()
}

async fn numeric_with(entries: &[(i64, &str)]) -> Num {
    let t = numeric(&unique("ts")).await;
    for (stamp, value) in entries {
        t.insert(*stamp, *value).await.unwrap();
    }
    t
}

#[tokio::test]
async fn redisson_aggregate_reports_only_what_was_asked_for() {
    use Aggregation::*;
    let t = numeric_with(&[(1, "4")]).await;
    let buckets = t.aggregate(0..=10, bucket_ms(10), &[Avg]).await.unwrap();
    let bucket = &buckets[0];
    assert_eq!(bucket.get(Avg), Some(4.0));
    assert_eq!(bucket.get(Max), None);
    assert_eq!(bucket.get(Sum), None);
    assert_eq!(bucket.values(), &[(Avg, 4.0)]);
}

#[tokio::test]
async fn redisson_aggregate_skips_empty_buckets() {
    let t = numeric_with(&[(0, "1"), (5000, "2")]).await;
    let buckets = t
        .aggregate(0..=10_000, bucket_ms(100), &[Aggregation::Count])
        .await
        .unwrap();
    assert_eq!(starts(&buckets), [0, 5000]);
}

#[tokio::test]
async fn redisson_aggregate_negative_timestamps() {
    let t = numeric_with(&[(-30, "1"), (-10, "2"), (10, "3")]).await;
    let buckets = t
        .aggregate(-100..=100, bucket_ms(20), &[Aggregation::Count])
        .await
        .unwrap();
    assert_eq!(starts(&buckets), [-40, -20, 0]);
}

#[tokio::test]
async fn redisson_aggregate_filter_by_value() {
    use Aggregation::*;
    let t = numeric(&unique("ts")).await;
    for i in 0..10 {
        t.insert(i, &i.to_string()).await.unwrap();
    }
    let buckets = t
        .aggregate(0..=100, bucket_ms(100), &[Count, Min, Max])
        .filter_by_value(3.0, 6.0)
        .await
        .unwrap();
    assert_eq!(buckets[0].get(Count), Some(4.0));
    assert_eq!(buckets[0].get(Min), Some(3.0));
    assert_eq!(buckets[0].get(Max), Some(6.0));
    assert!(t
        .aggregate(0..=100, bucket_ms(100), &[Count])
        .filter_by_value(100.0, 200.0)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn redisson_aggregate_filter_by_label() {
    use Aggregation::*;
    let t = numeric(&unique("ts")).await;
    t.insert(1, "10").label("cpu").await.unwrap();
    t.insert(2, "20").label("mem").await.unwrap();
    t.insert(3, "30").label("cpu").await.unwrap();
    t.insert(4, "40").await.unwrap();
    let cpu = t
        .aggregate(0..=100, bucket_ms(100), &[Sum, Count])
        .label("cpu")
        .await
        .unwrap();
    assert_eq!(cpu[0].get(Sum), Some(40.0));
    let plain = t
        .aggregate(0..=100, bucket_ms(100), &[Sum])
        .unlabelled()
        .await
        .unwrap();
    assert_eq!(plain[0].get(Sum), Some(40.0));
    assert!(t
        .aggregate(0..=100, bucket_ms(100), &[Count])
        .label("nope")
        .await
        .unwrap()
        .is_empty());
}

const SPREAD: [Aggregation; 4] = [
    Aggregation::StdDevPopulation,
    Aggregation::StdDevSample,
    Aggregation::VariancePopulation,
    Aggregation::VarianceSample,
];

fn close(actual: Option<f64>, expected: f64, offset: f64) {
    let actual = actual.expect("no value");
    assert!(
        (actual - expected).abs() <= offset,
        "{actual} is not within {offset} of {expected}"
    );
}

#[tokio::test]
async fn redisson_aggregate_variance() {
    use Aggregation::*;
    let t = numeric(&unique("ts")).await;
    for (i, v) in ["2", "4", "4", "4", "5", "5", "7", "9"].iter().enumerate() {
        t.insert(i as i64, *v).await.unwrap();
    }
    let b = &t.aggregate(0..=100, bucket_ms(100), &SPREAD).await.unwrap()[0];
    assert_eq!(b.get(StdDevPopulation), Some(2.0));
    assert_eq!(b.get(VariancePopulation), Some(4.0));
    close(b.get(VarianceSample), 32.0 / 7.0, 1e-12);
    close(b.get(StdDevSample), (32.0f64 / 7.0).sqrt(), 1e-12);
}

#[tokio::test]
async fn redisson_aggregate_sample_variance_of_one_value_is_undefined() {
    use Aggregation::*;
    let t = numeric_with(&[(1, "5")]).await;
    let b = &t.aggregate(0..=100, bucket_ms(100), &SPREAD).await.unwrap()[0];
    assert_eq!(b.get(StdDevPopulation), Some(0.0));
    assert_eq!(b.get(VariancePopulation), Some(0.0));
    assert_eq!(b.get(StdDevSample), None);
    assert_eq!(b.get(VarianceSample), None);
}

#[tokio::test]
async fn redisson_aggregate_keeps_precision_on_large_close_values() {
    use Aggregation::*;
    let t = numeric_with(&[
        (1, "1000000000.1"),
        (2, "1000000000.2"),
        (3, "1000000000.3"),
    ])
    .await;
    let b = &t
        .aggregate(0..=100, bucket_ms(100), &[Avg, VariancePopulation])
        .await
        .unwrap()[0];
    close(b.get(Avg), 1_000_000_000.2, 1e-6);
    close(b.get(VariancePopulation), 0.0066666, 1e-6);
}

#[tokio::test]
async fn redisson_aggregate_ignores_expired_entries() {
    use Aggregation::*;
    let t = numeric(&unique("ts")).await;
    t.insert(1, "10").await.unwrap();
    t.insert(2, "20").ttl(ms(300)).await.unwrap();
    let before = t
        .aggregate(0..=100, bucket_ms(100), &[Count])
        .await
        .unwrap();
    assert_eq!(before[0].get(Count), Some(2.0));
    sleep(ms(500)).await;
    let after = t
        .aggregate(0..=100, bucket_ms(100), &[Count, Sum])
        .await
        .unwrap();
    assert_eq!(after[0].get(Sum), Some(10.0));
}

/// Encodes every value as 8 big-endian bytes of an `f64`: not text, so `aggregate` refuses it.
#[derive(Clone)]
struct F64BeCodec;

impl redissun::Codec for F64BeCodec {
    fn encode<T: serde::Serialize + ?Sized>(&self, value: &T) -> redissun::Result<bytes::Bytes> {
        let text = serde_json::to_string(value).map_err(|e| Error::Codec(e.to_string()))?;
        let number: f64 = text.parse().unwrap_or(0.0);
        Ok(bytes::Bytes::copy_from_slice(&number.to_be_bytes()))
    }

    fn decode<T: serde::de::DeserializeOwned>(&self, bytes: &[u8]) -> redissun::Result<T> {
        let raw: [u8; 8] = bytes
            .try_into()
            .map_err(|_| Error::Codec("not 8 bytes".into()))?;
        serde_json::from_str(&f64::from_be_bytes(raw).to_string())
            .map_err(|e| Error::Codec(e.to_string()))
    }
}

#[tokio::test]
async fn redisson_aggregate_rejects_a_binary_codec() {
    let t: TimeSeries<f64, f64, F64BeCodec> = client()
        .await
        .with_codec(F64BeCodec)
        .time_series(unique("ts"));
    t.insert(1, &10.0).await.unwrap();
    let err = t
        .aggregate(0..=100, bucket_ms(100), &[Aggregation::Avg])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("codec"), "{err}");
}

#[tokio::test]
async fn redisson_aggregate_rejects_a_value_that_is_not_a_finite_number() {
    for bad in ["not a number", "inf", "-inf", "nan", "infinity"] {
        let t = numeric_with(&[(1, "10"), (2, bad)]).await;
        let err = t
            .aggregate(0..=100, bucket_ms(100), &[Aggregation::Avg])
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("is not a finite number"),
            "{bad}: {err}"
        );
    }
}

#[tokio::test]
async fn redisson_aggregate_reports_an_overflow_java_can_read() {
    use Aggregation::*;
    let t = numeric_with(&[(1, "1e308"), (2, "1e308")]).await;
    let b = &t
        .aggregate(0..=100, bucket_ms(100), &[Sum, Avg])
        .await
        .unwrap()[0];
    assert_eq!(b.get(Sum), Some(f64::INFINITY));
    assert_eq!(b.get(Avg), Some(1e308));
}

#[tokio::test]
async fn redisson_aggregate_avg_survives_a_sum_that_cannot_be_represented() {
    let t = numeric(&unique("ts")).await;
    for i in 0..20 {
        t.insert(i, "1e307").await.unwrap();
    }
    let b = &t
        .aggregate(0..=100, bucket_ms(100), &[Aggregation::Avg])
        .await
        .unwrap()[0];
    assert_eq!(b.get(Aggregation::Avg), Some(1e307));
}

#[tokio::test]
async fn redisson_aggregate_at_the_bottom_of_the_long_range() {
    let t = numeric_with(&[(i64::MIN, "1")]).await;
    let buckets = t
        .aggregate(
            i64::MIN..=0,
            Duration::from_secs(3600),
            &[Aggregation::Count],
        )
        .await
        .unwrap();
    assert_eq!(starts(&buckets), [i64::MIN]);
}

#[tokio::test]
async fn redisson_aggregate_bucket_must_survive_conversion_to_millis() {
    let t = numeric_with(&[(1, "1")]).await;
    let err = t
        .aggregate(
            0..=100,
            Duration::from_nanos(999_999),
            &[Aggregation::Count],
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Config(_)), "{err}");
    assert!(err.to_string().contains("millisecond"), "{err}");
    assert_eq!(
        t.aggregate(
            0..=100,
            Duration::from_secs(i64::MAX as u64),
            &[Aggregation::Count]
        )
        .await
        .unwrap()
        .len(),
        1
    );
}

// Redisson's `DoubleCodec`, `LongCodec` and `IntegerCodec` all write numbers as text; here that is
// `StringCodec` and `JsonCodec` reading `f64` values.
#[tokio::test]
async fn redisson_aggregate_under_every_codec_the_message_recommends() {
    use Aggregation::*;
    let name = unique("ts-codecs");
    let writer = numeric(&name).await;
    writer.insert(0, "1.5").await.unwrap();
    writer.insert(1, "2.5").await.unwrap();
    let json: TimeSeries<f64, String, JsonCodec> = client().await.time_series(name.clone());
    for buckets in [
        writer
            .aggregate(0..=10, Duration::from_secs(1), &[Count, Avg])
            .await
            .unwrap(),
        json.aggregate(0..=10, Duration::from_secs(1), &[Count, Avg])
            .await
            .unwrap(),
    ] {
        assert_eq!(buckets[0].get(Count), Some(2.0));
        assert_eq!(buckets[0].get(Avg), Some(2.0));
    }
}

// A null aggregation cannot be passed in Rust, so `testAggregateRejectsANullAggregation` is not ported.

#[tokio::test]
async fn redisson_aggregate_argument_validation() {
    let t = numeric_with(&[(1, "1")]).await;
    for bucket in [Duration::ZERO, Duration::from_micros(10)] {
        let err = t
            .aggregate(0..=100, bucket, &[Aggregation::Avg])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");
        assert!(err.to_string().contains("bucket"), "{err}");
    }
    let err = t.aggregate(0..=100, bucket_ms(10), &[]).await.unwrap_err();
    assert!(matches!(err, Error::Config(_)), "{err}");
    assert!(err.to_string().contains("aggregation"), "{err}");
}

#[tokio::test]
async fn redisson_aggregate_empty_range_and_empty_collection() {
    let t = numeric(&unique("ts")).await;
    assert!(t
        .aggregate(0..=100, bucket_ms(10), &[Aggregation::Avg])
        .await
        .unwrap()
        .is_empty());
    t.insert(500, "1").await.unwrap();
    assert!(t
        .aggregate(0..=100, bucket_ms(10), &[Aggregation::Avg])
        .await
        .unwrap()
        .is_empty());
}

// ---- read_after (Redisson's readTail) ----

fn values(entries: Vec<TimeSeriesEntry<String, String>>) -> Vec<String> {
    entries.into_iter().map(|e| e.value).collect()
}

#[tokio::test]
async fn redisson_read_tail() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(10, "a"), (20, "b"), (30, "c")]).await;
    assert_eq!(
        t.read_after(10).await.unwrap(),
        [entry(20, "b"), entry(30, "c")]
    );
    assert!(t.read_after(30).await.unwrap().is_empty());
    assert_eq!(t.read_after(i64::MIN).await.unwrap().len(), 3);
}

// A negative count is not a `usize`; `0` means no limit, as in Redisson.
#[tokio::test]
async fn redisson_read_tail_count_and_label() {
    let t = ts(&unique("ts")).await;
    for i in 1..=10 {
        let label = if i % 2 == 0 { "even" } else { "odd" };
        t.insert(i, &format!("v{i}")).label(label).await.unwrap();
    }
    assert_eq!(
        values(t.read_after(0).count(3).await.unwrap()),
        strings(&["v1", "v2", "v3"])
    );
    assert_eq!(
        values(t.read_after(0).label("even").count(2).await.unwrap()),
        strings(&["v2", "v4"])
    );
    assert!(t.read_after(0).unlabelled().await.unwrap().is_empty());
    assert_eq!(t.read_after(0).count(0).await.unwrap().len(), 10);
}

#[tokio::test]
async fn redisson_read_tail_at_the_edge_of_the_long_range() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(i64::MAX, "max"), (0, "zero")]).await;
    assert!(t.read_after(i64::MAX).await.unwrap().is_empty());
    assert_eq!(values(t.read_after(0).await.unwrap()), strings(&["max"]));
}

#[tokio::test]
async fn redisson_read_tail_ignores_expired_entries() {
    let t = ts(&unique("ts")).await;
    t.insert(10, "kept").await.unwrap();
    t.insert(20, "dying").ttl(ms(300)).await.unwrap();
    assert_eq!(t.read_after(0).await.unwrap().len(), 2);
    sleep(ms(500)).await;
    assert_eq!(values(t.read_after(0).await.unwrap()), strings(&["kept"]));
}

#[tokio::test]
async fn redisson_read_tail_above_two_to_the_fifty_three() {
    for base in [1i64 << 53, (1i64 << 53) + 1000, 1i64 << 60] {
        let t = ts(&unique("ts")).await;
        for d in (0..=16).step_by(2) {
            t.insert(base + d, &format!("v{d}")).await.unwrap();
        }
        let stored: Vec<i64> = t
            .range_entries(..)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.timestamp)
            .collect();
        for cursor in base - 1..=base + 17 {
            let expected: Vec<i64> = stored.iter().copied().filter(|s| *s > cursor).collect();
            let got: Vec<i64> = t
                .read_after(cursor)
                .await
                .unwrap()
                .into_iter()
                .map(|e| e.timestamp)
                .collect();
            assert_eq!(got, expected, "base {base} cursor {cursor}");
        }
    }
}

#[tokio::test]
async fn redisson_read_tail_never_ends_inside_a_timestamp() {
    let t = ts(&unique("ts")).await;
    let run: Vec<(i64, String)> = (0..150).map(|i| (1000, format!("v{i}"))).collect();
    t.extend(run).await.unwrap();
    t.insert(1001, "next").await.unwrap();
    assert_eq!(t.read_after(0).count(100).await.unwrap().len(), 150);
    let mut cursor = i64::MIN;
    let mut seen = Vec::new();
    loop {
        let batch = t.read_after(cursor).count(100).await.unwrap();
        if batch.is_empty() {
            break;
        }
        for e in batch {
            cursor = e.timestamp;
            seen.push(e.value);
        }
    }
    assert_eq!(seen.len(), 151);
    assert_eq!(seen.last().map(String::as_str), Some("next"));
}

// ---- info ----

#[tokio::test]
async fn redisson_info_counts_what_eviction_has_not_reclaimed() {
    let t = ts(&unique("ts")).await;
    t.insert(10, "kept").await.unwrap();
    t.insert(20, "dying").ttl(ms(300)).await.unwrap();
    t.insert(30, "also dying").ttl(ms(300)).await.unwrap();
    sleep(ms(500)).await;
    let info = t.info().await.unwrap();
    assert_eq!(info.len, 1);
    assert_eq!(info.total_entries, 3);
    assert_eq!(info.first_timestamp, Some(10));
    assert_eq!(info.last_timestamp, Some(10));
}

#[tokio::test]
async fn redisson_info_reports_the_collection_time_to_live() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "a").await.unwrap();
    assert_eq!(t.info().await.unwrap().ttl, None);
    assert!(t.expire(Duration::from_secs(600)).await.unwrap());
    assert!(t
        .info()
        .await
        .unwrap()
        .ttl
        .is_some_and(|d| d > Duration::ZERO));
    assert!(t.persist().await.unwrap());
    assert_eq!(t.info().await.unwrap().ttl, None);
}

#[tokio::test]
async fn redisson_info_at_the_edge_of_the_long_range() {
    let t = ts(&unique("ts")).await;
    fill(&t, [(i64::MIN, "min"), (i64::MAX, "max")]).await;
    let info = t.info().await.unwrap();
    assert_eq!(info.first_timestamp, Some(i64::MIN));
    assert_eq!(info.last_timestamp, Some(i64::MAX));
}

#[tokio::test]
async fn redisson_info_with_a_time_to_live_past_fourteen_digits() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "a").await.unwrap();
    t.expire(Duration::from_secs(365 * 4000 * 86_400))
        .await
        .unwrap();
    let ttl = t.info().await.unwrap().ttl.unwrap();
    assert!(ttl.as_millis() > 100_000_000_000_000, "{ttl:?}");
}

#[tokio::test]
async fn redisson_info_of_a_collection_that_has_entirely_expired() {
    let t = ts(&unique("ts")).await;
    let block: Vec<(i64, String)> = (0..50).map(|i| (i, format!("v{i}"))).collect();
    t.extend(block).ttl(ms(1)).await.unwrap();
    sleep(ms(200)).await;
    let info = t.info().await.unwrap();
    assert_eq!(info.len, 0);
    assert_eq!(info.total_entries, 50);
    assert_eq!(info.first_timestamp, None);
    assert_eq!(info.last_timestamp, None);
    assert_eq!(info.first_timestamp, t.first_timestamp().await.unwrap());
    assert_eq!(info.last_timestamp, t.last_timestamp().await.unwrap());
}

// `extend(..).ttl(..)` cannot take a negative interval; the past expiry is written with Redisson's layout instead.
#[tokio::test]
async fn redisson_size_counts_an_entry_with_a_negative_expiration_as_expired() {
    let name = unique("ts");
    let t = ts(&name).await;
    t.insert(7, "gone")
        .ttl(Duration::from_secs(600))
        .await
        .unwrap();
    let ttl = format!("redissun__ts_ttl:{{{name}}}");
    raw_command(&[
        "EVAL",
        "local m = redis.call('zrangebyscore', KEYS[1], 7, 7)[1]; \
         redis.call('zadd', KEYS[2], 1, m); return 1;",
        "2",
        &name,
        &ttl,
    ])
    .await;
    t.insert(8, "live").await.unwrap();
    assert_eq!(t.range(0..=100).await.unwrap(), strings(&["live"]));
    assert_eq!(t.len().await.unwrap(), 1);
    let info = t.info().await.unwrap();
    assert_eq!(info.len, 1);
    assert_eq!(info.first_timestamp, Some(8));
    assert_eq!(info.last_timestamp, Some(8));
}

#[tokio::test]
async fn redisson_rename_leaves_the_destination_mirroring_the_source() {
    let (src_name, dst_name) = (unique("ts-src"), unique("ts-dst"));
    let src = ts(&src_name).await;
    src.insert(1, "a").await.unwrap();
    src.remove_all(1).await.unwrap();
    let dst = ts(&dst_name).await;
    fill(&dst, (1..=5).map(|i| (i, format!("d{i}")))).await;
    src.rename(&dst_name).await.unwrap();
    let renamed = ts(&dst_name).await;
    assert_eq!(renamed.len().await.unwrap(), 0);
    assert!(renamed.range(0..=100).await.unwrap().is_empty());
    assert_eq!(int_reply(&raw_command(&["EXISTS", &dst_name]).await), 0);
    assert_eq!(
        int_reply(&raw_command(&["EXISTS", &format!("redissun__ts_ttl:{{{dst_name}}}")]).await),
        0
    );
    renamed.insert(3, "fresh").await.unwrap();
    renamed.insert(9, "later").await.unwrap();
    assert_eq!(
        renamed.range(0..=100).await.unwrap(),
        strings(&["fresh", "later"])
    );
    assert_eq!(renamed.len().await.unwrap(), 2);
}

// ---- comparing policies: set_if_less, set_if_greater, set_sum ----

#[tokio::test]
async fn redisson_add_policies_collapse_duplicates_to_one_entry() {
    let fill_num = |t: Num| async move {
        for v in ["9", "2", "7"] {
            t.insert(5, v).await.unwrap();
        }
        t
    };
    let t = fill_num(numeric(&unique("ts")).await).await;
    assert!(!t.set_if_less(5, "3").await.unwrap());
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["9", "2", "7"]));
    assert!(t.set_if_less(5, "1").await.unwrap());
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["1"]));

    let g = fill_num(numeric(&unique("ts")).await).await;
    assert!(!g.set_if_greater(5, "8").await.unwrap());
    assert!(g.set_if_greater(5, "10").await.unwrap());
    assert_eq!(g.range(0..=10).await.unwrap(), strings(&["10"]));

    let sum = fill_num(numeric(&unique("ts")).await).await;
    assert!(!sum.set_sum(5, "1").await.unwrap());
    assert_eq!(sum.range(0..=10).await.unwrap(), strings(&["19"]));
}

#[tokio::test]
async fn redisson_add_policies_ignore_expired_entries() {
    let t = numeric(&unique("ts")).await;
    t.insert(5, "1").ttl(ms(200)).await.unwrap();
    sleep(ms(400)).await;
    assert!(t.set_if_less(5, "100").await.unwrap());
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["100"]));
    assert_eq!(t.len().await.unwrap(), 1);

    let sum = numeric(&unique("ts")).await;
    sum.insert(5, "50").ttl(ms(200)).await.unwrap();
    sum.insert(5, "3").await.unwrap();
    sleep(ms(400)).await;
    assert!(!sum.set_sum(5, "1").await.unwrap());
    assert_eq!(sum.range(0..=10).await.unwrap(), strings(&["4"]));
}

#[tokio::test]
async fn redisson_the_comparing_policies_in_sequence() {
    let t = numeric_with(&[(1, "5"), (2, "5")]).await;
    assert!(!t.set_if_less(1, "9").await.unwrap());
    assert!(t.set_if_less(2, "1").await.unwrap());
    assert!(t.set_if_less(3, "0").await.unwrap());
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["5", "1", "0"]));
    assert!(t.set_if_greater(1, "6").await.unwrap());
    assert!(!t.set_if_greater(2, "0").await.unwrap());
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["6", "1", "0"]));
    assert!(t.set_sum(9, "1").await.unwrap());
    assert!(!t.set_sum(9, "2").await.unwrap());
    assert_eq!(t.get(9).await.unwrap().as_deref(), Some("3"));
}

#[tokio::test]
async fn redisson_add_policies_carry_labels_and_time_to_live() {
    let t = numeric(&unique("ts")).await;
    t.set_sum(5, "1").label("cpu").await.unwrap();
    t.set_sum(5, "2").label("mem").await.unwrap();
    assert_eq!(
        t.range_entries(0..=10).await.unwrap(),
        [labelled(5, "3", "mem")]
    );
    t.set_sum(9, "1").ttl(ms(200)).await.unwrap();
    assert_eq!(t.len().await.unwrap(), 2);
    sleep(ms(400)).await;
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["3"]));
}

#[tokio::test]
async fn redisson_add_policies_honour_retention() {
    let t = numeric(&unique("ts")).await;
    t.set_sum(1000, "1").await.unwrap();
    t.set_sum(1100, "2").retention(ms(50)).await.unwrap();
    assert_eq!(t.range(0..=10_000).await.unwrap(), strings(&["2"]));
    assert!(!t.set_sum(900, "5").retention(ms(50)).await.unwrap());
    assert_eq!(t.range(0..=10_000).await.unwrap(), strings(&["2"]));
}

#[tokio::test]
async fn redisson_add_policies_require_a_numeric_codec() {
    let name = unique("ts");
    let t: TimeSeries<f64, String, F64BeCodec> = client()
        .await
        .with_codec(F64BeCodec)
        .time_series(name.clone());
    t.insert(1, &10.0).await.unwrap();
    let less = t.set_if_less(1, &5.0).await.unwrap_err();
    assert!(
        less.to_string()
            .contains(&format!("set_if_less on '{name}'")),
        "{less}"
    );
    assert!(less.to_string().contains("StringCodec"), "{less}");
    let sum = t.set_sum(1, &5.0).await.unwrap_err();
    assert!(
        sum.to_string().contains(&format!("set_sum on '{name}'")),
        "{sum}"
    );
    let agg = t
        .aggregate(0..=10, ms(1), &[Aggregation::Sum])
        .await
        .unwrap_err();
    assert!(agg.to_string().contains(&format!("'{name}'")), "{agg}");
}

#[tokio::test]
async fn redisson_add_policies_reject_values_that_are_not_finite_numbers() {
    for bad in ["abc", "inf", "-inf", "nan"] {
        let t = numeric_with(&[(5, "1")]).await;
        let err = t.set_sum(5, bad).await.unwrap_err();
        assert!(
            err.to_string().contains("is not a finite number"),
            "{bad}: {err}"
        );
    }
    let stored = numeric_with(&[(5, "not a number")]).await;
    let err = stored.set_if_less(5, "1").await.unwrap_err();
    assert!(err.to_string().contains("is not a finite number"), "{err}");
    let over = numeric(&unique("ts")).await;
    over.set_sum(5, "1e308").await.unwrap();
    let err = over.set_sum(5, "1e308").await.unwrap_err();
    assert!(err.to_string().contains("sum at timestamp"), "{err}");
}

#[tokio::test]
async fn redisson_removing_more_members_than_one_call_can_carry() {
    let t = numeric(&unique("ts")).await;
    let five: Vec<(i64, String)> = (0..1200).map(|i| (5, (i + 1).to_string())).collect();
    t.extend(five).await.unwrap();
    assert_eq!(t.get_all(5).await.unwrap().len(), 1200);
    assert!(!t.set_sum(5, "0").await.unwrap());
    assert_eq!(t.get_all(5).await.unwrap(), [(1200 * 1201 / 2).to_string()]);
    let six: Vec<(i64, String)> = (0..1200).map(|i| (6, i.to_string())).collect();
    t.extend(six).await.unwrap();
    assert_eq!(t.remove_all(6).await.unwrap().len(), 1200);
    assert!(t.get_all(6).await.unwrap().is_empty());

    let u = numeric(&unique("ts")).await;
    let all: Vec<(i64, String)> = (0..1200).map(|i| (i, i.to_string())).collect();
    u.extend(all).await.unwrap();
    assert_eq!(u.pop_first_many(700).await.unwrap().len(), 700);
    assert_eq!(u.remove_range(0..=2000).await.unwrap(), 500);
    assert_eq!(u.len().await.unwrap(), 0);
}

// Redisson's `LongCodec`, `IntegerCodec` and `DoubleCodec` are `JsonCodec` with `i64` and `f64` values here.
#[tokio::test]
async fn redisson_add_policies_under_every_codec_the_message_recommends() {
    let l: TimeSeries<i64, String, JsonCodec> = client().await.time_series(unique("ts"));
    assert!(l.set_sum(1, &2i64).await.unwrap());
    assert!(!l.set_sum(1, &3i64).await.unwrap());
    assert_eq!(l.get(1).await.unwrap(), Some(5));
    l.set_sum(2, &9_007_199_254_740_993i64).await.unwrap();
    l.set_sum(2, &9_007_199_254_740_993i64).await.unwrap();
    assert_eq!(l.get(2).await.unwrap(), Some(18_014_398_509_481_984));

    let i: TimeSeries<i32, String, JsonCodec> = client().await.time_series(unique("ts"));
    i.set_sum(1, &2).await.unwrap();
    i.set_if_greater(1, &7).await.unwrap();
    assert_eq!(i.get(1).await.unwrap(), Some(7));

    let d: TimeSeries<f64, String, JsonCodec> = client().await.time_series(unique("ts"));
    d.set_sum(1, &0.1).await.unwrap();
    d.set_sum(1, &0.2).await.unwrap();
    assert_eq!(d.get(1).await.unwrap(), Some(0.1 + 0.2));
    d.set_if_less(1, &0.05).await.unwrap();
    assert_eq!(d.get(1).await.unwrap(), Some(0.05));
}

#[tokio::test]
async fn redisson_a_sum_is_rendered_as_short_as_it_can_be() {
    let t = numeric(&unique("ts")).await;
    t.set_sum(1, "0.1").await.unwrap();
    t.set_sum(1, "0").await.unwrap();
    assert_eq!(t.get(1).await.unwrap().as_deref(), Some("0.1"));
    t.set_sum(2, "0.1").await.unwrap();
    t.set_sum(2, "0.2").await.unwrap();
    let two = t.get(2).await.unwrap().unwrap();
    assert_eq!(two, "0.30000000000000004");
    assert_eq!(two.parse::<f64>().unwrap(), 0.1 + 0.2);
}

// ---- add (Redisson's addAndGet) ----

#[tokio::test]
async fn redisson_add_and_get_keeps_the_total_outside_the_entries() {
    let t = numeric(&unique("ts")).await;
    t.add(1, "100").ttl(ms(300)).await.unwrap();
    sleep(ms(500)).await;
    assert!(t.range(0..=10).await.unwrap().is_empty());
    assert_eq!(t.add(2, "5").await.unwrap(), 105.0);
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["105"]));
}

#[tokio::test]
async fn redisson_add_and_get_ignores_entries_added_by_other_means() {
    let t = numeric(&unique("ts")).await;
    t.add(1, "10").await.unwrap();
    t.insert(2, "999").await.unwrap();
    t.set(3, "-777").await.unwrap();
    assert_eq!(t.add(4, "5").await.unwrap(), 15.0);
    assert_eq!(
        t.range(0..=10).await.unwrap(),
        strings(&["10", "999", "-777", "15"])
    );
}

#[tokio::test]
async fn redisson_add_and_get_records_a_late_increment_at_the_last_timestamp() {
    let t = numeric(&unique("ts")).await;
    t.add(10, "1").await.unwrap();
    assert_eq!(t.add(9, "1").await.unwrap(), 2.0);
    assert_eq!(t.range_entries(0..=100).await.unwrap(), [entry(10, "2")]);
    assert_eq!(t.add(11, "1").await.unwrap(), 3.0);
    assert_eq!(
        t.range_entries(0..=100).await.unwrap(),
        [entry(10, "2"), entry(11, "3")]
    );
    assert!(t.try_insert(1, "0").await.unwrap());
}

#[tokio::test]
async fn redisson_add_and_get_from_several_threads_loses_nothing() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::Arc;
    let name = unique("ts");
    let stamp = Arc::new(AtomicI64::new(0));
    let (tasks, each) = (8, 100);
    let mut handles = Vec::new();
    for _ in 0..tasks {
        let t = numeric(&name).await;
        let stamp = stamp.clone();
        handles.push(tokio::spawn(async move {
            for _ in 0..each {
                t.add(stamp.fetch_add(1, Ordering::SeqCst) + 1, "1")
                    .await
                    .unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let t = numeric(&name).await;
    assert_eq!(
        t.add(stamp.fetch_add(1, Ordering::SeqCst) + 1, "0")
            .await
            .unwrap(),
        f64::from(tasks * each)
    );
    let mut previous = -1.0;
    for value in t.range(0..=i64::MAX).await.unwrap() {
        let current: f64 = value.parse().unwrap();
        assert!(current >= previous, "{current} after {previous}");
        previous = current;
    }
}

#[tokio::test]
async fn redisson_add_and_get_keeps_its_total_through_an_eviction_pass() {
    let t = numeric(&unique("ts")).await;
    t.add(1, "100").ttl(ms(300)).await.unwrap();
    sleep(ms(500)).await;
    assert_eq!(t.len().await.unwrap(), 0);
    assert_eq!(t.add(2, "5").await.unwrap(), 105.0);
}

#[tokio::test]
async fn redisson_add_and_get_refuses_an_amount_too_small_to_record() {
    let t = numeric(&unique("ts")).await;
    let err = t.add(1, "1e-300").await.unwrap_err();
    assert!(
        err.to_string().contains("too small to change a total"),
        "{err}"
    );
    assert_eq!(t.len().await.unwrap(), 0);
    t.add(1, "1").await.unwrap();
    assert_eq!(t.add(2, "0").await.unwrap(), 1.0);
}

#[tokio::test]
async fn redisson_add_and_get_leaves_the_total_where_the_history_is_when_it_cannot_finish() {
    let name = unique("ts");
    let t = numeric(&name).await;
    t.add(1, "5").await.unwrap();
    raw_command(&[
        "HSET",
        &format!("redissun__ts_seq:{{{name}}}"),
        "id",
        "999999999999999999999",
    ])
    .await;
    let err = t.add(2, "7").await.unwrap_err();
    assert!(err.to_string().contains("sequence overflow"), "{err}");
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["5"]));
}

#[tokio::test]
async fn redisson_add_and_get_in_sequence() {
    let t = numeric(&unique("ts")).await;
    assert_eq!(t.add(1, "1").await.unwrap(), 1.0);
    assert_eq!(t.add(2, "2").await.unwrap(), 3.0);
    assert_eq!(t.add(3, "3").await.unwrap(), 6.0);
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["1", "3", "6"]));
    assert_eq!(t.add(4, "1").await.unwrap(), 7.0);
    assert_eq!(t.add(4, "1").await.unwrap(), 8.0);
    assert_eq!(t.get_all(4).await.unwrap(), strings(&["8"]));
}

#[tokio::test]
async fn redisson_add_and_get_carries_labels_and_time_to_live() {
    let t = numeric(&unique("ts")).await;
    t.add(1, "1").label("cpu").await.unwrap();
    t.add(2, "2").label("cpu").await.unwrap();
    assert_eq!(
        t.range_entries(0..=10).label("cpu").await.unwrap(),
        [labelled(1, "1", "cpu"), labelled(2, "3", "cpu")]
    );
    assert_eq!(t.labels(..).await.unwrap(), strings(&["cpu"]));
}

#[tokio::test]
async fn redisson_add_and_get_refuses_what_it_cannot_add() {
    let t = numeric(&unique("ts")).await;
    for bad in ["abc", "inf", "-inf", "nan"] {
        let err = t.add(1, bad).await.unwrap_err();
        assert!(
            err.to_string().contains("is not a finite number"),
            "{bad}: {err}"
        );
    }
    assert_eq!(t.len().await.unwrap(), 0);
    t.add(1, "1e308").await.unwrap();
    let err = t.add(2, "1e308").await.unwrap_err();
    assert!(err.to_string().contains("total at timestamp"), "{err}");

    let name = unique("ts-binary");
    let binary: TimeSeries<f64, String, F64BeCodec> = client()
        .await
        .with_codec(F64BeCodec)
        .time_series(name.clone());
    for stamp in [1, 2] {
        let err = binary.add(stamp, &1.0).await.unwrap_err();
        assert!(
            err.to_string().contains(&format!("add on '{name}'")),
            "{err}"
        );
    }
}

#[tokio::test]
async fn redisson_add_and_get_under_the_other_numeric_codecs() {
    let l: TimeSeries<i64, String, JsonCodec> = client().await.time_series(unique("ts"));
    assert_eq!(l.add(1, &5i64).await.unwrap(), 5.0);
    assert_eq!(l.add(2, &7i64).await.unwrap(), 12.0);
    assert_eq!(l.get(2).await.unwrap(), Some(12));
    let d: TimeSeries<f64, String, JsonCodec> = client().await.time_series(unique("ts"));
    assert_eq!(d.add(1, &0.1).await.unwrap(), 0.1);
    assert_eq!(d.add(2, &0.2).await.unwrap(), 0.3);
    assert_eq!(d.get(2).await.unwrap(), Some(0.3));
}

// `copy` is not ported; the rename half of `testAddAndGetSurvivesTheCollectionBeingRenamedAndCopied`.
#[tokio::test]
async fn redisson_add_and_get_survives_the_collection_being_renamed() {
    let t = numeric(&unique("ts")).await;
    t.add(1, "7").await.unwrap();
    assert_eq!(t.add(2, "2").await.unwrap(), 9.0);
    let moved_name = unique("ts-moved");
    t.rename(&moved_name).await.unwrap();
    let moved = numeric(&moved_name).await;
    assert_eq!(moved.add(3, "1").await.unwrap(), 10.0);
}

// ---- insert (Redisson's add(TimeSeriesAddArgs)) ----

#[tokio::test]
async fn redisson_add_args() {
    let t = ts(&unique("ts")).await;
    assert!(t.insert(5, "a").await.unwrap());
    assert!(t.insert(5, "b").await.unwrap());
    assert_eq!(t.get_all(5).await.unwrap(), strings(&["a", "b"]));
    assert_eq!(t.len().await.unwrap(), 2);
}

#[tokio::test]
async fn redisson_add_args_carries_label_and_time_to_live() {
    let t = ts(&unique("ts")).await;
    t.insert(1, "a").label("cpu").await.unwrap();
    t.insert(2, "b").ttl(ms(300)).await.unwrap();
    assert_eq!(
        t.range_entries(0..=10).await.unwrap(),
        [labelled(1, "a", "cpu"), entry(2, "b")]
    );
    assert_eq!(t.range(0..=10).label("cpu").await.unwrap(), strings(&["a"]));
    sleep(ms(500)).await;
    assert_eq!(t.range(0..=10).await.unwrap(), strings(&["a"]));
}

#[tokio::test]
async fn redisson_add_args_is_refused_only_by_its_own_retention() {
    let t = ts(&unique("ts")).await;
    assert!(t.insert(1000, "old").retention(ms(100)).await.unwrap());
    assert!(t.insert(1200, "new").retention(ms(100)).await.unwrap());
    assert_eq!(t.range(0..=10_000).await.unwrap(), strings(&["new"]));
    assert!(!t.insert(900, "way back").retention(ms(100)).await.unwrap());
    assert!(t.get_all(900).await.unwrap().is_empty());
}

// `testDeprecatedAddOverloadsAgreeWithTheArgumentsObject` is not ported: redissun has one `insert` builder, no overloads.
