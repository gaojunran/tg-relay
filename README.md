# tg-relay

Stream a Telegram chat's (group or private) messages through your own async transform and post
the result back on a fixed cadence — without duplicating or losing a message. `[[sources]]` can
watch several chats at once, each with its own reply target.

[中文说明](README.zh-CN.md) · [设计文档](docs/design.md)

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

That is the whole contract. The framework handles scheduling, cursors,
deduplication, rate limiting and crash recovery.

## Why

Telegram bots cannot read group history, and many groups do not admit bots. If
you need "read a group, transform each message, post the result", you must be a
**user account** over MTProto. This is a small, opinionated framework for that
job — about 1,000 lines, built on `grammers-client` and `sqlx`.

## Quick start

```bash
mise install                 # 或手工装 rust 1.89+
cp relay.toml.example relay.toml
# put api_id / api_hash in relay.toml, or export TG_API_ID=... TG_API_HASH=...
cargo run --release -- login
cargo run --release -- run
```

The Telegram app credentials come from https://my.telegram.org. Either write `api_id` / `api_hash`
into `relay.toml`, or leave them out and export `TG_API_ID` / `TG_API_HASH`; the environment wins.

Or watch several chats at once, each replying to its own target (`[[sources]]` overrides the
single `source_chat` / `target_chat` pair above):

```toml
[[sources]]
chat = "@group"
target_chat = "@group"

[[sources]]
chat = "@some_user"
target_chat = "@some_user"
```

Then edit `src/transform.rs`.

## Send a message

One-off send that reuses `relay.toml` and the saved session — no window, cursor or dedup.
It goes to `target_chat` unless `--chat` overrides it:

```bash
cargo run --release -- send --text "hello"                 # to target_chat
printf 'line 1\nline 2' | cargo run --release -- send       # text from stdin
cargo run --release -- send --chat me --text "note to self" # override, e.g. Saved Messages
```

`--chat` accepts `@username`, a numeric chat id (looked up in the dialog list), or `me`.

## Guarantees

| Property | How |
|---|---|
| At-most-once (optional) | With `outbound_tag = true`, every output carries a one-off emoji tag; before sending we scan the target's recent history for the full tag |
| At-least-once | `sources` rows are only marked done inside the commit of a completed window |
| Ordering | Outputs are ordered by their window's first source message id, then by sequence |
| Backlog first | `ingest` pages forward from the cursor, so the oldest pending messages are the first input |
| Two pacers | Fetch cadence and send cadence are independent, both configurable in seconds |

The one gap that cannot be closed by any single mechanism is a crash between
"message sent" and "state persisted". The optional tag lookup (`outbound_tag`,
off by default) covers it; with it off, only the state machine and cursor remain.

## Where things live

- `src/relay.rs` — pull, transform, send, cursors
- `src/store.rs` — SQLite access
- `src/pacer.rs` — cadence
- `src/transform.rs` — **your code**
- `migrations/` — schema

Design notes, trade-offs and the crash-recovery argument live in
[docs/design.md](docs/design.md).
