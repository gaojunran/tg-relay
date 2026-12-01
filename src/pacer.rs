//! 节拍器：限定「两次动作之间的最小间隔」。
//!
//! 拉取与发送共用同一个类型，只是间隔不同、调用位置不同：
//!
//! - 拉取节拍：两次 `ingest` 之间，防止过度轮询
//! - 发送节拍：两条发送之间，防止被 Telegram 限流（跨窗口连续计时）
//!
//! 语义：`wait()` 只等待不记账，`mark()` 才推进相位。这样发送失败不会
//! 占用节拍额度，下一次重试可以立刻进行。

use std::time::{Duration, Instant};
use tokio::time::sleep;

pub struct Pacer {
    interval: Duration,
    last: Option<Instant>,
}

impl Pacer {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            last: None,
        }
    }

    /// 等到可以执行下一次动作为止；首次调用不等。
    pub async fn wait(&self) {
        let Some(last) = self.last.filter(|_| !self.interval.is_zero()) else {
            return;
        };
        if let Some(remaining) = self.interval.checked_sub(last.elapsed()) {
            sleep(remaining).await;
        }
    }

    /// 完成一次动作后调用，推进相位。
    pub fn mark(&mut self) {
        self.last = Some(Instant::now());
    }
}
