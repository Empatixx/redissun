//! Tests of `NonReentrantLock`, Redisson's `RedissonNonReentrantLock`. Ported from Redisson 4.8.0
//! `RedissonNonReentrantLockTest` (`redisson_<snake_case>`), plus own tests; a tokio task is the owner.

mod common;

use common::{client, unique};
use redissun::{Error, LockTarget, NonReentrantLock};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;

async fn lock(name: &str) -> NonReentrantLock {
    client().await.non_reentrant_lock(name.to_string())
}

#[tokio::test]
async fn redisson_contending_thread_blocks_and_acquires_on_release() {
    let name = unique("nrl");
    let first = lock(&name).await;
    let g = first.lock().await.unwrap();
    let acquired = Arc::new(AtomicBool::new(false));
    let (other, flag) = (lock(&name).await, acquired.clone());
    let waiter = tokio::spawn(async move {
        let g = other.lock().await.unwrap();
        flag.store(true, Ordering::SeqCst);
        g.unlock().await.unwrap();
    });
    sleep(Duration::from_millis(300)).await;
    assert!(!acquired.load(Ordering::SeqCst));
    g.unlock().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    assert!(acquired.load(Ordering::SeqCst));
    assert!(!first.is_locked().await.unwrap());
}

#[tokio::test]
async fn redisson_same_thread_reacquire_throws() {
    let l = lock(&unique("nrl")).await;
    let g = l.lock().await.unwrap();
    assert!(matches!(l.lock().await, Err(Error::LockReentry(_))));
    assert!(matches!(l.try_lock().await, Err(Error::LockReentry(_))));
    assert!(matches!(
        l.lock().timeout(Duration::from_millis(100)).await,
        Err(Error::LockReentry(_))
    ));
    assert!(l.is_held_by_current().await.unwrap());
    g.unlock().await.unwrap();
    assert!(!l.is_locked().await.unwrap());
}

#[tokio::test]
async fn redisson_cross_instance_same_thread_reentry_throws() {
    let name = unique("nrl");
    // Two handles from one client, as Redisson's two `RLock`s from one `RedissonClient`: the same owner.
    let client = client().await;
    let (a, b) = (
        client.non_reentrant_lock(name.clone()),
        client.non_reentrant_lock(name),
    );
    let g = a.lock().await.unwrap();
    let again = tokio::time::timeout(Duration::from_secs(5), b.lock())
        .await
        .expect("a reentry fails at once");
    assert!(matches!(again, Err(Error::LockReentry(_))));
    assert!(matches!(b.try_lock().await, Err(Error::LockReentry(_))));
    assert!(b.is_held_by_current().await.unwrap());
    g.unlock().await.unwrap();
    assert!(!a.is_locked().await.unwrap());
    assert!(!b.is_locked().await.unwrap());
}

#[tokio::test]
async fn another_task_only_waits() {
    let name = unique("nrl");
    let l = lock(&name).await;
    let _g = l.lock().await.unwrap();
    let other = lock(&name).await;
    assert!(
        tokio::spawn(async move { other.try_lock().await.unwrap().is_none() })
            .await
            .unwrap()
    );
    assert!(l.force_unlock().await.unwrap());
}

#[tokio::test]
async fn it_can_be_part_of_a_multi_lock() {
    let client = client().await;
    let (a, b) = (unique("nrl"), unique("nrl"));
    let targets: [LockTarget; 2] = [
        client.non_reentrant_lock(a.clone()).into(),
        client.lock(b.clone()).into(),
    ];
    let multi = client.multi_lock(targets).unwrap();
    let g = multi.lock().await.unwrap();
    assert!(client
        .non_reentrant_lock(a.clone())
        .is_locked()
        .await
        .unwrap());
    g.unlock().await.unwrap();
    assert!(!client.non_reentrant_lock(a).is_locked().await.unwrap());
}
