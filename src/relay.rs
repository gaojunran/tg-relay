//! 转发中继：拉取 → 流式转换 → 发送。
//!
//! 不重不漏靠三层：
//!   1. 游标：只处理 id 大于游标的源消息；未提交的会把游标退回去
//!   2. 状态机：sources 主键去重；outputs 独立记录每条产出
//!   3. 出站标记：每条输出前缀一次性标记，发送前在目标群历史里回查

use anyhow::{anyhow, Result};
use grammers_client::{Client, InvocationError};
use grammers_session::types::PeerRef;
use rand::Rng;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{info, warn};

use crate::config::Config;
use crate::pacer::Pacer;
use crate::store::{now, SourceRow, Store};

const TAG_ALPHABET: [char; 6] = ['🟥', '🟧', '🟨', '🟩', '🟦', '🟪'];
const TAG_LENGTH: usize = 8;

/// 转换函数：拿到一个窗口的源消息，流式吐出要发的内容。
///
/// 用 `Pin<Box<dyn Stream>>` 而不是 async generator，是为了让用户能用
/// `async_stream::stream! { ... yield ... }` 写，跟 Python 的 `async for / yield` 一致。
pub type OutStream<'a> = Pin<Box<dyn futures::Stream<Item = String> + Send + 'a>>;

pub type Transform = Arc<
    dyn for<'a> Fn(&'a [grammers_client::message::Message], &'a mut Ctx) -> OutStream<'a>
        + Send
        + Sync,
>;

/// 跨窗口状态：内存缓存 + 脏标记，窗口提交时统一落库。
pub struct Ctx {
    scope: String,
    persisted: HashMap<String, String>,
    dirty: Vec<(String, String)>,
}

impl Ctx {
    pub fn new(scope: impl Into<String>, persisted: HashMap<String, String>) -> Self {
        Self {
            scope: scope.into(),
            persisted,
            dirty: Vec::new(),
        }
    }

    /// 用于日志与错误信息。
    pub fn scope(&self) -> &str {
        &self.scope
    }

    pub fn get(&self, key: &str) -> Option<String> {
        self.dirty
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .or_else(|| self.persisted.get(key).cloned())
    }

    pub fn set(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.dirty.push((key.into(), value.into()));
    }

    pub fn take_dirty(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.dirty)
    }
}

pub struct Relay {
    pub client: Client,
    pub store: Store,
    pub cfg: Config,
    pub source: PeerRef,
    pub target: PeerRef,
    pub send_pacer: Pacer,
    pub fetch_pacer: Pacer,
}

fn new_tag() -> String {
    let mut rng = rand::thread_rng();
    (0..TAG_LENGTH)
        .map(|_| TAG_ALPHABET[rng.gen_range(0..TAG_ALPHABET.len())])
        .collect()
}

fn tag_prefix(tag: &str) -> String {
    tag.chars().take(TAG_LENGTH / 2).collect()
}

/// 在目标群最近 200 条里找带这个标记的那条，用于弥合「发出去了但没落库」的崩溃窗口。
async fn find_by_tag(client: &Client, target: PeerRef, tag: &str) -> Result<Option<i32>> {
    let prefix = tag_prefix(tag);
    let mut it = client.iter_messages(target).limit(200);
    while let Some(m) = it.next().await? {
        if m.outgoing() && m.text().contains(&prefix) {
            return Ok(Some(m.id()));
        }
    }
    Ok(None)
}

impl Relay {
    pub async fn new(client: Client, cfg: Config) -> Result<Self> {
        let store = Store::open(&cfg.db_path).await?;
        let source = resolve(&client, &cfg.source_chat).await?;
        let target = resolve(&client, &cfg.target_chat).await?;
        let send_pacer = Pacer::new(cfg.send_interval());
        let fetch_pacer = Pacer::new(cfg.fetch_interval());
        Ok(Self {
            client,
            store,
            cfg,
            source,
            target,
            send_pacer,
            fetch_pacer,
        })
    }

    fn source_id(&self) -> i64 {
        peer_id(self.source)
    }

    /// 拉取游标之后的**最早**一批消息并入库，返回新入队数量。
    ///
    /// 关键：`offset_id(cursor)` + `reverse()` 让服务端从游标之后正序返回，
    /// 于是积压的旧消息就是「第一批输入」，不会被 `fetch_limit` 把最早的截掉。
    /// 拉完这一批，游标推进到最后一条——下一轮接着往后拉，逐页消化。
    pub async fn ingest(&self) -> Result<usize> {
        let chat_id = self.source_id();
        self.store.rewind_cursor_if_needed(chat_id).await?;
        let mut last = self.store.cursor(chat_id).await?;

        // 首次启动且不需要补发积压：把游标直接推到最后一条，从此刻开始跟。
        if !self.cfg.backfill && last == 0 {
            if let Some(newest) = self
                .client
                .iter_messages(self.source)
                .limit(1)
                .next()
                .await?
            {
                last = newest.id() as i64;
                self.store.set_cursor(chat_id, last).await?;
                info!("backfill disabled, starting from id={last}");
            }
        }

        let mut it = self
            .client
            .iter_messages(self.source)
            .offset_id(last.max(0) as i32)
            .reverse(true)
            .limit(self.cfg.fetch_limit);

        let mut fresh = 0usize;
        let mut max_id = last;
        while let Some(m) = it.next().await? {
            let id = m.id() as i64;
            if id <= last {
                continue;
            }
            self.store
                .enqueue_source(chat_id, id, m.date().as_second())
                .await?;
            fresh += 1;
            max_id = max_id.max(id);
        }
        if fresh > 0 {
            self.store.set_cursor(chat_id, max_id).await?;
            info!("ingested {fresh} msg(s) up to id={max_id}");
        }
        Ok(fresh)
    }

    /// 处理一个窗口：喂输入 → 流式产出并逐条发送。
    /// 返回本窗口产出的条数。
    pub async fn run_window(&mut self, transform: &Transform) -> Result<usize> {
        let chat_id = self.source_id();
        let rows: Vec<SourceRow> = self.store.take_new(chat_id, self.cfg.window_size).await?;
        if rows.is_empty() {
            return Ok(0);
        }

        // 过期的源消息直接跳过
        let cutoff = now() - self.cfg.max_source_age as i64;
        let stale: Vec<i64> = rows
            .iter()
            .filter(|r| r.msg_date < cutoff)
            .map(|r| r.msg_id)
            .collect();
        let rows: Vec<SourceRow> = if stale.is_empty() {
            rows
        } else {
            self.store
                .set_source_state(chat_id, &stale, "skipped")
                .await?;
            rows.into_iter()
                .filter(|r| !stale.contains(&r.msg_id))
                .collect()
        };
        if rows.is_empty() {
            return Ok(0);
        }

        let ids: Vec<i64> = rows.iter().map(|r| r.msg_id).collect();
        let window_key = ids[0];
        self.store
            .set_source_state(chat_id, &ids, "processing")
            .await?;

        let tid: Vec<i32> = ids.iter().map(|i| *i as i32).collect();
        let msgs = self.client.get_messages_by_id(self.source, &tid).await?;
        let present: Vec<_> = msgs.into_iter().flatten().collect();
        let present_ids: Vec<i64> = present.iter().map(|m| m.id() as i64).collect();
        let gone: Vec<i64> = ids
            .iter()
            .copied()
            .filter(|i| !present_ids.contains(i))
            .collect();
        if !gone.is_empty() {
            self.store
                .set_source_state(chat_id, &gone, "skipped")
                .await?;
        }
        if present.is_empty() {
            return Ok(0);
        }

        // 窗口内流式转换
        let persisted = self.store.load_ctx(&chat_id.to_string()).await?;
        let mut ctx = Ctx::new(chat_id.to_string(), persisted);
        let mut produced = 0usize;
        let mut seq = self.store.next_seq(chat_id, window_key).await?;
        {
            let mut stream = transform(&present, &mut ctx);
            while let Some(text) = futures::StreamExt::next(&mut stream).await {
                if text.trim().is_empty() {
                    continue;
                }
                let tag = new_tag();
                self.store
                    .add_output(chat_id, window_key, seq, &text, &tag)
                    .await?;
                seq += 1;
                produced += 1;
                // 立刻发：不等输入读完
                self.drain(chat_id).await?;
            }
        }

        // 窗口收尾
        self.drain(chat_id).await?;
        crate::transform::on_window_committed(&mut ctx, present.len());
        let dirty = ctx.take_dirty();
        if !dirty.is_empty() {
            self.store.save_ctx(&chat_id.to_string(), &dirty).await?;
        }
        self.store
            .set_source_state(chat_id, &present_ids, "done")
            .await?;
        info!(
            "window {window_key}..{} -> {produced} output(s) [scope={}]",
            ids[ids.len() - 1],
            ctx.scope()
        );
        Ok(produced)
    }

    /// 把当前待发输出按顺序发完；每条发送前经过全局节拍器。
    pub async fn drain(&mut self, chat_id: i64) -> Result<usize> {
        let mut sent = 0usize;
        loop {
            let batch = self.store.take_unsent(chat_id, self.cfg.send_batch).await?;
            if batch.is_empty() {
                return Ok(sent);
            }
            let n = batch.len();
            for row in batch {
                if let Some(existing) = find_by_tag(&self.client, self.target, &row.tag).await? {
                    self.store
                        .mark_sent(row.out_id, Some(existing as i64))
                        .await?;
                    info!("adopted already-sent output {} as {existing}", row.out_id);
                    continue;
                }

                self.send_pacer.wait().await;
                let body = format!("{}\n{}", row.tag, row.text);
                match self.client.send_message(self.target, &body).await {
                    Ok(m) => {
                        self.store
                            .mark_sent(row.out_id, Some(m.id() as i64))
                            .await?;
                        self.send_pacer.mark();
                        sent += 1;
                    }
                    Err(InvocationError::Rpc(e)) if e.name == "FLOOD" => {
                        let secs = flood_seconds(&e);
                        let wait = secs.min(self.cfg.flood_wait_cap);
                        warn!("FloodWait {secs}s, sleeping {wait}s");
                        sleep(Duration::from_secs(wait)).await;
                        return Ok(sent);
                    }
                    Err(e) => {
                        let state = self
                            .store
                            .bump_failed_output(row.out_id, &e.to_string(), self.cfg.max_attempts)
                            .await?;
                        warn!("send failed for output {} -> {state}: {e}", row.out_id);
                        let backoff = self.cfg.send_interval().max(Duration::from_secs(1));
                        sleep(backoff).await;
                    }
                }
            }
            // 若这一批全是失败重试，避免死循环：失败项留在 pending，交给下一轮。
            if n < self.cfg.send_batch || !self.store.any_unsent(chat_id).await? {
                return Ok(sent);
            }
        }
    }

    /// 一次完整生命周期：拉取 → 逐窗口转换并发送。
    ///
    /// 拉取前经过拉取节拍器，所以两次 `ingest` 之间必然间隔 `fetch_interval`；
    /// 首轮不等，积压立即开始消化。
    pub async fn run_cycle(&mut self, transform: &Transform) -> Result<()> {
        self.fetch_pacer.wait().await;
        self.ingest().await?;
        self.fetch_pacer.mark();
        loop {
            let produced = self.run_window(transform).await?;
            if produced == 0 {
                break;
            }
        }
        Ok(())
    }
}

fn flood_seconds(e: &grammers_client::sender::RpcError) -> u64 {
    // TDLib/grammers 把等待秒数放在错误描述里，形如 "FLOOD_WAIT (12)"
    let s = e.to_string();
    let digits: String = s
        .chars()
        .skip_while(|c| !c.is_ascii_digit())
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().unwrap_or(30)
}

pub async fn resolve(client: &Client, name: &str) -> Result<PeerRef> {
    if let Some(peer) = client
        .resolve_username(name.trim_start_matches('@'))
        .await?
    {
        if let Some(r) = peer.to_ref().await.map_err(|e| anyhow!("{e}"))? {
            return Ok(r);
        }
    }
    Err(anyhow!("无法解析会话 {name}"))
}

pub fn peer_id(p: PeerRef) -> i64 {
    p.id.bare_id_unchecked()
}
