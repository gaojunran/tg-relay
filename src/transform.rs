//! 用户的转换逻辑。替换掉 `transform()` 的实现即可。
//!
//! 用 `async_stream::stream!` 写，跟 Python 版的 `async for ... yield` 几乎一致：
//!
//! ```ignore
//! let s = stream! {
//!     for m in msgs {
//!         if m.outgoing() { continue; }
//!         yield m.text().to_uppercase();
//!     }
//! };
//! ```

use crate::relay::{Ctx, OutStream, Transform};
use std::sync::Arc;

/// 真正的转换实现。
pub fn transform<'a>(
    msgs: &'a [grammers_client::message::Message],
    ctx: &'a mut Ctx,
) -> OutStream<'a> {
    let _ = &ctx; // 转换函数里可以用 ctx.get / ctx.set 读写跨窗口状态
    Box::pin(async_stream::stream! {
        for m in msgs {
            // 跳过自己发的消息，防止发回同一个群时自激
            if m.outgoing() {
                continue;
            }
            let text = m.text().trim();
            if text.is_empty() {
                continue;
            }
            // TODO: 换成你的逻辑（正则、翻译、LLM 调用……）
            yield text.to_uppercase();
        }
    })
}

/// 窗口提交前的钩子，用来演示 `ctx` 的读写。转换函数里也可以用同样的方式。
pub fn on_window_committed(ctx: &mut Ctx, produced: usize) {
    let prev: u64 = ctx
        .get("windows_done")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    ctx.set("windows_done", (prev + 1).to_string());
    let total: u64 = ctx
        .get("msgs_seen")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    ctx.set("msgs_seen", (total + produced as u64).to_string());
}

/// `start_from = "custom"` 时，框架用它决定启动游标从哪里开始。
///
/// 返回 unix 秒（UTC）；启动时游标会被挪到该时刻**之前（含）最后一条**消息上，
/// 之后的消息当作积压处理（已处理过的靠 sources 主键去重，不会重发）。
/// 返回 `None` 会在启动时报错。
///
/// 一个算「今天 04:00（东八区）」的例子：
///
/// ```ignore
/// pub fn custom_start() -> Option<i64> {
///     const HOUR: i64 = 3600;
///     let now = std::time::SystemTime::now()
///         .duration_since(std::time::UNIX_EPOCH).ok()?.as_secs() as i64;
///     // +8h 当作东八区的“墙上时间”，截断到当天 0 点，再还原回 UTC 秒
///     let day_start_cst = (now + 8 * HOUR) / (24 * HOUR) * (24 * HOUR) - 8 * HOUR;
///     Some(day_start_cst + 4 * HOUR)
/// }
/// ```
pub fn custom_start() -> Option<i64> {
    None
}

/// 把函数包成 `Arc`，避免每轮重复构造。
pub fn transform_arc() -> Transform {
    Arc::new(transform)
}
