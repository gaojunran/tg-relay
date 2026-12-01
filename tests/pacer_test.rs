//! 离线单测：不联网，只测节拍与排序这些纯逻辑。

use std::time::{Duration, Instant};

#[path = "../src/pacer.rs"]
mod pacer;

use pacer::Pacer;

/// 发送节拍：两次发送之间必须间隔
#[tokio::test]
async fn pacer_enforces_interval() {
    let mut p = Pacer::new(Duration::from_millis(120));
    let t0 = Instant::now();
    p.wait().await; // 首次不等
    p.mark();
    p.wait().await; // 第二次必须等满
    p.mark();
    let elapsed = t0.elapsed();
    assert!(
        elapsed >= Duration::from_millis(110),
        "第二次发送前应至少等 120ms，实际 {elapsed:?}"
    );
}

#[tokio::test]
async fn zero_interval_is_noop() {
    let mut p = Pacer::new(Duration::ZERO);
    let t0 = Instant::now();
    for _ in 0..5 {
        p.wait().await;
        p.mark();
    }
    assert!(
        t0.elapsed() < Duration::from_millis(50),
        "间隔为 0 时不该等待"
    );
}

/// 首次调用不等：积压应当立即开始消化
#[tokio::test]
async fn first_call_does_not_wait() {
    let mut p = Pacer::new(Duration::from_secs(60));
    let t0 = Instant::now();
    p.wait().await;
    assert!(t0.elapsed() < Duration::from_millis(50));
    p.mark();
}

/// 已经等够了就不该再睡
#[tokio::test]
async fn no_wait_when_interval_already_elapsed() {
    let mut p = Pacer::new(Duration::from_millis(50));
    p.mark();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let t0 = Instant::now();
    p.wait().await;
    assert!(t0.elapsed() < Duration::from_millis(30));
}
