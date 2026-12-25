# tg-relay

把一个 Telegram 会话（群或私聊）的消息流式交给你的异步转换器，再把结果按固定节拍发出去，
**不重不漏**。也可以在 `[[sources]]` 里同时监听多个会话，每个源指定自己的回复目标。

[English](README.md) · [设计文档](docs/design.md)

```rust
pub fn transform<'a>(msgs: &'a [Message], ctx: &'a mut Ctx) -> OutStream<'a> {
    Box::pin(async_stream::stream! {
        for m in msgs {
            if m.outgoing() { continue; }
            yield m.text().trim().to_uppercase();
        }
    })
}
```

这就是全部接口。调度、游标、去重、限频、崩溃恢复都由框架负责。

## 为什么需要它

Bot API 读不到群历史，很多群也不放 bot 进来。要「读群 → 转换 → 发出去」，
必须以**用户账号**身份走 MTProto。这个框架专做这一件事，约一千行，
建立在 `grammers-client` 与 `sqlx` 之上。

## 快速开始

```bash
mise install                 # 或手工装 rust 1.89+
cp relay.toml.example relay.toml
# 把 api_id / api_hash 写进 relay.toml，或者 export TG_API_ID=... TG_API_HASH=...
cargo run --release -- login
cargo run --release -- run
```

Telegram 应用凭据从 https://my.telegram.org 拿。可以写进 `relay.toml` 的 `api_id` / `api_hash`，
也可以留空、改用环境变量——环境变量优先。

也可以写成多个源，每个源各自回复到指定会话（`[[sources]]` 优先于上面的单源 `source_chat` / `target_chat`）：

```toml
[[sources]]
chat = "@group"
target_chat = "@group"

[[sources]]
chat = "@some_user"
target_chat = "@some_user"
```

然后改 `src/transform.rs`。

## 手动发送

复用 `relay.toml` 与已保存会话的一次性发送，不经过窗口、游标和去重。默认发到 `target_chat`，
`--chat` 可覆盖：

```bash
cargo run --release -- send --text "hello"                 # 发到 target_chat
printf 'line 1\nline 2' | cargo run --release -- send       # 从 stdin 读正文
cargo run --release -- send --chat me --text "note to self" # 覆盖，例如收藏夹
```

`--chat` 支持 `@username`、数字 chat id（在对话框列表里查找）或 `me`。

## 保证

| 性质 | 实现方式 |
|---|---|
| 至多一次（可选） | `outbound_tag = true` 时，每条输出带一次性 emoji 标记；发送前在目标群近期历史里回查完整标记 |
| 至少一次 | `sources` 只在窗口完整提交时标记为完成 |
| 顺序 | 输出按其窗口首条源消息 id、再按序号排序 |
| 积压优先 | `ingest` 从游标向后分页，最老的积压就是第一批输入 |
| 两个节拍 | 拉取节拍与发送节拍相互独立，都以秒配置 |

唯一无法靠单一机制消除的缺口是「已发出」与「已落库」之间的崩溃窗口，
可选的出站标记回查（`outbound_tag`，默认关闭）负责弥合它；关着时只剩状态机与游标。

## 代码结构

- `src/relay.rs` — 拉取、转换、发送、游标
- `src/store.rs` — SQLite 访问
- `src/pacer.rs` — 节拍
- `src/transform.rs` — **你的代码**
- `migrations/` — 表结构

设计取舍与崩溃恢复的论证见 [docs/design.md](docs/design.md)。
