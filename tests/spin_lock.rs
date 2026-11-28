//! Tests of `SpinLock`, Redisson's `RedissonSpinLock`. Ported from Redisson 4.8.0 `RedissonSpinLockTest`
//! (`redisson_<snake_case>`); a tokio task is the owner where Redisson uses a thread.

mod common;

use common::{client, connect_with, subscribed_channels, unique};
use redissun::{BackOff, Error, Object, SpinLock};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

async fn spin(name: &str) -> SpinLock {
    client().await.spin_lock(name.to_string())
}

#[tokio::test]
async fn redisson_try_lock_wait() {
    let name = unique("spin");
    let holder = spin(&name).await;
    let held = tokio::spawn(async move { std::mem::forget(holder.lock().await.unwrap()) });
    held.await.unwrap();
    let lock = spin(&name).await;
    let started = Instant::now();
    assert!(lock
        .lock()
        .timeout(Duration::from_secs(3))
        .await
        .unwrap()
        .is_none());
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(2900) && waited < Duration::from_millis(3600),
        "{waited:?}"
    );
    assert!(lock.force_unlock().await.unwrap());
}

#[tokio::test]
async fn redisson_force_unlock() {
    let lock = spin(&unique("spin")).await;
    let guard = lock.lock().await.unwrap();
    assert!(lock.force_unlock().await.unwrap());
    assert!(!lock.is_locked().await.unwrap());
    assert!(matches!(guard.unlock().await, Err(Error::LockNotHeld)));
}

#[tokio::test]
async fn redisson_expire() {
    let name = unique("spin");
    let lock = spin(&name).await;
    let guard = lock.lock().lease(Duration::from_secs(2)).await.unwrap();
    let started = Instant::now();
    let other = spin(&name).await;
    tokio::spawn(async move {
        let g = other.lock().await.unwrap();
        assert!(started.elapsed() < Duration::from_millis(2400));
        g.unlock().await.unwrap();
    })
    .await
    .unwrap();
    assert!(matches!(guard.unlock().await, Err(Error::LockNotHeld)));
}

#[tokio::test]
async fn redisson_auto_expire() {
    let name = unique("spin");
    let url = common::redis_url().await;
    let held = name.clone();
    // The holder's runtime ends with the thread, and its watchdog with it, as Redisson's `shutdown`.
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let client = redissun::Client::builder()
                .url(url)
                .lock_lease(Duration::from_secs(2))
                .build()
                .await
                .unwrap();
            std::mem::forget(client.spin_lock(held).lock().await.unwrap());
        });
    })
    .join()
    .unwrap();
    let lock = spin(&name).await;
    assert!(lock.is_locked().await.unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    while lock.is_locked().await.unwrap() {
        assert!(Instant::now() < deadline, "the lease never ran out");
        sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn redisson_get_hold_count() {
    let lock = spin(&unique("spin")).await;
    assert_eq!(lock.hold_count().await.unwrap(), 0);
    let g = lock.lock().await.unwrap();
    assert_eq!(lock.hold_count().await.unwrap(), 1);
    g.unlock().await.unwrap();
    assert_eq!(lock.hold_count().await.unwrap(), 0);
    let g1 = lock.lock().await.unwrap();
    let g2 = lock.lock().await.unwrap();
    assert_eq!(lock.hold_count().await.unwrap(), 2);
    g2.unlock().await.unwrap();
    assert_eq!(lock.hold_count().await.unwrap(), 1);
    g1.unlock().await.unwrap();
    assert_eq!(lock.hold_count().await.unwrap(), 0);
}

#[tokio::test]
async fn redisson_is_held_by_current_thread_other_thread() {
    let name = unique("spin");
    let lock = spin(&name).await;
    let g = lock.lock().await.unwrap();
    let other = spin(&name).await;
    assert!(
        !tokio::spawn(async move { other.is_held_by_current().await.unwrap() })
            .await
            .unwrap()
    );
    assert!(lock.is_held_by_current().await.unwrap());
    g.unlock().await.unwrap();
    assert!(!lock.is_held_by_current().await.unwrap());
}

#[tokio::test]
async fn redisson_is_locked_other_thread() {
    let name = unique("spin");
    let lock = spin(&name).await;
    let g = lock.lock().await.unwrap();
    let other = spin(&name).await;
    assert!(
        tokio::spawn(async move { other.is_locked().await.unwrap() })
            .await
            .unwrap()
    );
    g.unlock().await.unwrap();
    assert!(!lock.is_locked().await.unwrap());
}

#[tokio::test]
async fn redisson_unlock_fail() {
    let name = unique("spin");
    let other = spin(&name).await;
    let (taken, wait_taken) = tokio::sync::oneshot::channel();
    let holder = tokio::spawn(async move {
        let g = other.lock().await.unwrap();
        taken.send(()).unwrap();
        sleep(Duration::from_millis(1000)).await;
        g.unlock().await.unwrap();
    });
    wait_taken.await.unwrap();
    let lock = spin(&name).await;
    // This task never took it, so it has nothing to release.
    assert!(!lock.is_held_by_current().await.unwrap());
    assert!(lock.try_lock().await.unwrap().is_none());
    holder.await.unwrap();
}

#[tokio::test]
async fn redisson_lock_unlock_and_reentrancy() {
    let name = unique("spin");
    let lock = spin(&name).await;
    lock.lock().await.unwrap().unlock().await.unwrap();
    let a = lock.try_lock().await.unwrap().unwrap();
    let b = lock.try_lock().await.unwrap().unwrap();
    b.unlock().await.unwrap();
    let other = spin(&name).await;
    assert!(
        tokio::spawn(async move { other.try_lock().await.unwrap().is_none() })
            .await
            .unwrap()
    );
    a.unlock().await.unwrap();
    assert!(!lock.is_locked().await.unwrap());
}

#[tokio::test]
async fn redisson_concurrency_multi_instance() {
    let name = unique("spin");
    let counter = Arc::new(AtomicUsize::new(0));
    let inside = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let client = connect_with(|b| b).await;
        let (name, counter, inside) = (name.clone(), counter.clone(), inside.clone());
        tasks.push(tokio::spawn(async move {
            let lock = client.spin_lock(name);
            for _ in 0..10 {
                let g = lock.lock().await.unwrap();
                assert!(!inside.swap(true, Ordering::SeqCst), "two holders at once");
                sleep(Duration::from_millis(2)).await;
                inside.store(false, Ordering::SeqCst);
                counter.fetch_add(1, Ordering::SeqCst);
                g.unlock().await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(counter.load(Ordering::SeqCst), 160);
}

#[tokio::test]
async fn redisson_try_lock_async_waits_for_the_release() {
    let name = unique("spin");
    let lock = spin(&name).await;
    let g = lock.lock().await.unwrap();
    let succeeded = Arc::new(AtomicBool::new(false));
    let (other, flag) = (spin(&name).await, succeeded.clone());
    let waiter = tokio::spawn(async move {
        let got = other
            .lock()
            .timeout(Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        flag.store(true, Ordering::SeqCst);
        got.unlock().await.unwrap();
    });
    sleep(Duration::from_millis(500)).await;
    assert!(!succeeded.load(Ordering::SeqCst));
    g.unlock().await.unwrap();
    waiter.await.unwrap();
    assert!(succeeded.load(Ordering::SeqCst));
}

#[tokio::test]
async fn redisson_try_lock_async_wait_time() {
    let name = unique("spin");
    let lock = spin(&name).await;
    let _g = lock.lock().await.unwrap();
    let other = spin(&name).await;
    let got = tokio::spawn(async move {
        other
            .lock()
            .timeout(Duration::from_secs(1))
            .await
            .unwrap()
            .is_some()
    })
    .await
    .unwrap();
    assert!(!got);
    lock.force_unlock().await.unwrap();
}

#[tokio::test]
async fn redisson_try_lock_async_failed_and_succeed() {
    let name = unique("spin");
    let lock = spin(&name).await;
    let g = lock.try_lock().await.unwrap().unwrap();
    let other = spin(&name).await;
    assert!(
        tokio::spawn(async move { other.try_lock().await.unwrap().is_none() })
            .await
            .unwrap()
    );
    g.unlock().await.unwrap();
}

#[tokio::test]
async fn redisson_in_cluster() {
    let topology = common::topology::Topology::cluster().await;
    let client = redissun::Client::builder()
        .url(topology.cluster_url())
        .build()
        .await
        .expect("could not connect to the cluster");
    let lock = client.spin_lock(unique("spin"));
    let g = lock.lock().await.unwrap();
    assert!(lock.is_locked().await.unwrap());
    g.unlock().await.unwrap();
    assert!(!lock.is_locked().await.unwrap());
}

// Own: a spin lock never subscribes and its unlock publishes nothing.
#[tokio::test]
async fn a_spin_lock_uses_no_channel() {
    let name = unique("spin");
    let lock = spin(&name).await;
    let g = lock.lock().await.unwrap();
    let other = spin(&name).await;
    let waiter = tokio::spawn(async move {
        other
            .lock()
            .timeout(Duration::from_secs(5))
            .await
            .unwrap()
            .map(std::mem::forget)
    });
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
        subscribed_channels(&format!("*{name}*")).await,
        0,
        "a spin lock waiter subscribed"
    );
    g.unlock().await.unwrap();
    assert!(waiter.await.unwrap().is_some());
    lock.force_unlock().await.unwrap();
}

#[tokio::test]
async fn back_offs_are_validated_and_kept() {
    let client = client().await;
    assert!(matches!(
        client.spin_lock_with(unique("spin"), BackOff::Constant(Duration::ZERO)),
        Err(Error::Config(_))
    ));
    let lock = client
        .spin_lock_with(unique("spin"), BackOff::constant())
        .unwrap();
    assert_eq!(lock.backoff(), BackOff::Constant(Duration::from_millis(64)));
    assert_eq!(client.spin_lock("x").backoff(), BackOff::default());
    let g = lock.lock().await.unwrap();
    assert!(lock.del().await.unwrap());
    assert!(matches!(g.unlock().await, Err(Error::LockNotHeld)));
}
