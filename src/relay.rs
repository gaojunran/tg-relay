//! 转发中继：拉取 → 流式转换 → 发送。
//!
//! 不重不漏靠三层：
//!   1. 游标：只处理 id 大于游标的源消息；未提交的会把游标退回去
//!   2. 状态机：sources 主键去重；outputs 独立记录每条产出
//!   3. 出站标记（可选，默认关闭）：每条输出前缀一次性标记，发送前在目标群历史里回查

use anyhow::{anyhow, Result};
use grammers_client::{Client, InvocationError};
use grammers_session::types::PeerRef;
use rand::Rng;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tracing::{info, warn};

use crate::config::{Config, StartFrom};
use crate::pacer::Pacer;

/// 拉取一次历史最多等这么久；超了就说明 Telegram 连接已经卡死，不会再回包。
const INGEST_TIMEOUT: Duration = Duration::from_secs(120);
use crate::store::{now, SourceRow, Store};

const TAG_ALPHABET: [char; 6] = ['🟥', '🟧', '🟨', '🟩', '🟦', '🟪'];
const TAG_LENGTH: usize = 8;

/// 同样的系统通知在这个窗口内只发一次，避免服务持续故障时刷屏。
const NOTICE_DEDUP: Duration = Duration::from_secs(300);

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
    notices: Vec<String>,
    failure: Option<String>,
}

impl Ctx {
    pub fn new(scope: impl Into<String>, persisted: HashMap<String, String>) -> Self {
        Self {
            scope: scope.into(),
            persisted,
            dirty: Vec::new(),
            notices: Vec::new(),
            failure: None,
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

    /// 给运营者的系统通知：不会发到目标会话，只走 `notify_chat`。
    /// 这是给业务转换器用的扩展点，仓库自带的示例转换器不调用，所以允许未使用。
    #[allow(dead_code)]
    pub fn notify(&mut self, text: impl Into<String>) {
        self.notices.push(text.into());
    }

    pub fn take_notices(&mut self) -> Vec<String> {
        std::mem::take(&mut self.notices)
    }

    /// 本窗口处理失败：框架不会把源消息标成 done，而是按退避重试（超过
    /// `max_attempts` 才停在 failed）。示例转换器不调用，所以允许未使用。
    #[allow(dead_code)]
    pub fn fail(&mut self, reason: impl Into<String>) {
        self.failure = Some(reason.into());
    }

    pub fn take_failure(&mut self) -> Option<String> {
        self.failure.take()
    }
}

/// 一个监听源：从哪个会话收消息（`source`），结果发到哪里（`target`，`dry_run` 时可以为空）。
/// `chat` 是配置里写的原始字符串，用来查该源自己的 `start_from`。
pub struct Feed {
    pub chat: String,
    pub source: PeerRef,
    pub target: Option<PeerRef>,
}

pub struct Relay {
    pub client: Client,
    pub store: Store,
    pub cfg: Config,
    /// 每个源与它的回复目标；游标、源消息、产出都按源会话 id 存在同一张表里
    pub feeds: Vec<Feed>,
    pub notify: Option<PeerRef>,
    pub send_pacer: Pacer,
    pub fetch_pacer: Pacer,
    last_notice: Option<(String, Instant)>,
}

fn new_tag() -> String {
    let mut rng = rand::thread_rng();
    (0..TAG_LENGTH)
        .map(|_| TAG_ALPHABET[rng.gen_range(0..TAG_ALPHABET.len())])
        .collect()
}

/// 在目标群最近 200 条里找带这个标记的那条，用于弥合「发出去了但没落库」的崩溃窗口。
/// 必须匹配完整标记：8 位取 4 位只剩 1296 种，200 条窗口下误认领概率约 14%。
async fn find_by_tag(client: &Client, target: PeerRef, tag: &str) -> Result<Option<i32>> {
    let mut it = client.iter_messages(target).limit(200);
    while let Some(m) = it.next().await? {
        if m.outgoing() && m.text().contains(tag) {
            return Ok(Some(m.id()));
        }
    }
    Ok(None)
}

impl Relay {
    pub async fn new(client: Client, cfg: Config) -> Result<Self> {
        let store = Store::open(&cfg.db_path).await?;
        let mut feeds = Vec::new();
        for (chat, target_chat) in cfg.source_targets()? {
            let source = resolve(&client, &chat).await?;
            // dry_run 不发送，目标会话允许不存在
            let target = if cfg.dry_run || target_chat.trim().is_empty() {
                None
            } else {
                Some(resolve(&client, &target_chat).await?)
            };
            feeds.push(Feed {
                chat,
                source,
                target,
            });
        }
        let send_pacer = Pacer::new(cfg.send_interval());
        let fetch_pacer = Pacer::new(cfg.fetch_interval());
        let notify = if cfg.notify_chat.trim().is_empty() {
            None
        } else {
            Some(resolve(&client, &cfg.notify_chat).await?)
        };
        Ok(Self {
            client,
            store,
            cfg,
            feeds,
            notify,
            send_pacer,
            fetch_pacer,
            last_notice: None,
        })
    }

    /// 按 `start_from` 调整每个源的起始游标，**只在启动时调用一次**。
    ///
    /// 放到 `ingest` 里会在每轮拉取时都往前跳，把处理期间新到的消息甩掉。
    pub async fn align_start_cursor(&self) -> Result<()> {
        for feed in &self.feeds {
            self.align_feed_cursor(feed).await?;
        }
        Ok(())
    }

    async fn align_feed_cursor(&self, feed: &Feed) -> Result<()> {
        let source = feed.source;
        let chat_id = peer_id(source);
        let last = self.store.cursor(chat_id).await?;
        let start_from = self.cfg.start_from_for(&feed.chat);
        let jump = match start_from {
            StartFrom::Oldest => false,
            StartFrom::NewestOnce => last == 0,
            StartFrom::NewestAlways => true,
            StartFrom::Custom => {
                // 代码给的起点（unix 秒）——每次启动都把游标重新对齐到它，
                // 已处理过的消息靠 sources 主键去重，不会重复发送
                let Some(at) = crate::transform::custom_start() else {
                    return Err(anyhow!(
                        "start_from = \"custom\" 需要 transform::custom_start() 返回一个 unix 秒"
                    ));
                };
                let at = at.clamp(i32::MIN as i64, i32::MAX as i64) as i32;
                // offset_date 取「该时刻之前（含）最近的一条」，游标停在它上面，
                // 下一轮 ingest 正好从这一刻之后开始
                let anchor = self
                    .client
                    .iter_messages(source)
                    .offset_date(at)
                    .limit(1)
                    .next()
                    .await?;
                match anchor {
                    Some(m) => {
                        let id = m.id() as i64;
                        self.store.set_cursor(chat_id, id).await?;
                        info!("start_from=Custom({at}) in chat {chat_id}, cursor at id={id}");
                    }
                    None => info!(
                        "start_from=Custom({at}), 会话 {chat_id} 里没有更早的消息，游标保持 {last}"
                    ),
                }
                return Ok(());
            }
        };
        if !jump {
            return Ok(());
        }
        let Some(newest) = self.client.iter_messages(source).limit(1).next().await? else {
            return Ok(());
        };
        let newest_id = newest.id() as i64;
        if newest_id > last {
            self.store.set_cursor(chat_id, newest_id).await?;
            info!("start_from={start_from:?} in chat {chat_id}, cursor starts at newest id={newest_id}");
        }
        Ok(())
    }

    /// 拉取游标之后的**最早**一批消息并入库，返回新入队数量。
    ///
    /// 关键：`offset_id(cursor)` + `reverse()` 让服务端从游标之后正序返回，
    /// 于是积压的旧消息就是「第一批输入」，不会被 `fetch_limit` 把最早的截掉。
    /// 拉完这一批，游标推进到最后一条——下一轮接着往后拉，逐页消化。
    pub async fn ingest(&self, source: PeerRef) -> Result<usize> {
        let chat_id = peer_id(source);
        self.store.rewind_cursor_if_needed(chat_id).await?;
        // 起始游标策略在启动时（`align_start_cursor`）已经应用过，这里只看游标。
        let last = self.store.cursor(chat_id).await?;

        let mut it = self
            .client
            .iter_messages(source)
            .offset_id(last.max(0) as i32)
            .reverse(true)
            .limit(self.cfg.fetch_limit);

        let mut scanned = 0usize;
        let mut fresh = 0usize;
        let mut max_id = last;
        while let Some(m) = it.next().await? {
            let id = m.id() as i64;
            if id <= last {
                continue;
            }
            scanned += 1;
            // 已在 sources 里的（已处理或已入队）不会重新插入，也不算 new
            if self
                .store
                .enqueue_source(chat_id, id, m.date().as_second())
                .await?
            {
                fresh += 1;
            }
            max_id = max_id.max(id);
        }
        // 即使一条新的都没有，也要把游标推过这一批，免得每轮都重扫
        if max_id > last {
            self.store.set_cursor(chat_id, max_id).await?;
            info!("ingested {fresh} new msg(s) (scanned {scanned}) up to id={max_id} in chat {chat_id}");
        }
        Ok(fresh)
    }

    /// 处理一个窗口：喂输入 → 流式产出并逐条发送。
    /// 返回本窗口产出的条数。
    pub async fn run_window(&mut self, source: PeerRef, transform: &Transform) -> Result<usize> {
        let chat_id = peer_id(source);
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
        let msgs = self.client.get_messages_by_id(source, &tid).await?;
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
                let tag = if self.cfg.outbound_tag {
                    new_tag()
                } else {
                    String::new()
                };
                self.store
                    .add_output(chat_id, window_key, seq, &text, &tag)
                    .await?;
                seq += 1;
                produced += 1;
                // 立刻发：不等输入读完
                self.drain(chat_id).await?;
            }
        }

        // 系统通知（查号失败等）只发给运营者，不进目标会话
        for notice in ctx.take_notices() {
            self.send_notice(&notice).await?;
        }

        // 窗口收尾
        self.drain(chat_id).await?;
        let failure = ctx.take_failure();
        if let Some(reason) = failure {
            // 本窗没有任何产出：把源消息退回重试，而不是当作已处理
            if produced == 0 {
                let terminal = self
                    .store
                    .bump_failed_sources(chat_id, &present_ids, &reason, self.cfg.max_attempts)
                    .await?;
                warn!(
                    "window {window_key}..{} failed, requeued for retry: {reason}（{terminal} 条已达上限）",
                    ids[ids.len() - 1]
                );
                return Ok(0);
            }
            // 已经发出内容才报失败：不能再重试，重复发送比漏发更难处理
            warn!(
                "window {window_key}..{} produced {produced} output(s) but reported failure, marking done: {reason}",
                ids[ids.len() - 1]
            );
        }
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
                let body = if row.tag.is_empty() {
                    row.text.clone()
                } else {
                    format!("{}\n{}", row.tag, row.text)
                };

                if self.cfg.dry_run {
                    self.store.mark_sent(row.out_id, None).await?;
                    info!("[dry_run] would send:\n{body}");
                    sent += 1;
                    continue;
                }

                let Some(target) = self
                    .feeds
                    .iter()
                    .find(|f| peer_id(f.source) == chat_id)
                    .and_then(|f| f.target)
                else {
                    return Err(anyhow!("源 {chat_id} 没有解析到目标会话，无法发送"));
                };

                if self.cfg.outbound_tag {
                    if let Some(existing) = find_by_tag(&self.client, target, &row.tag).await? {
                        self.store
                            .mark_sent(row.out_id, Some(existing as i64))
                            .await?;
                        info!("adopted already-sent output {} as {existing}", row.out_id);
                        continue;
                    }
                }

                self.send_pacer.wait().await;
                match self.client.send_message(target, &body).await {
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

    /// 系统通知：只发给 `notify_chat`，同样的内容在 `NOTICE_DEDUP` 内不重复发。
    async fn send_notice(&mut self, text: &str) -> Result<()> {
        let Some(target) = self.notify else {
            warn!("[notice] {text}");
            return Ok(());
        };
        if let Some((last, at)) = &self.last_notice {
            if last == text && at.elapsed() < NOTICE_DEDUP {
                return Ok(());
            }
        }
        match self
            .client
            .send_message(target, format!("[tg-relay] {text}"))
            .await
        {
            Ok(_) => {
                self.last_notice = Some((text.to_owned(), Instant::now()));
                Ok(())
            }
            Err(e) => {
                warn!("系统通知发送失败: {e}");
                Ok(())
            }
        }
    }

    /// 一次完整生命周期：逐个源拉取 → 逐窗口转换并发送。
    ///
    /// 拉取前经过拉取节拍器，所以两次 `ingest` 之间必然间隔 `fetch_interval`；
    /// 首轮不等，积压立即开始消化。入口仍在取回 source_id，供 `chat_id` 调用方使用。
    pub async fn run_cycle(&mut self, transform: &Transform) -> Result<()> {
        let sources: Vec<PeerRef> = self.feeds.iter().map(|f| f.source).collect();
        for source in sources {
            self.fetch_pacer.wait().await;
            // 卡死的时候 grammers 的 iter_messages 永远不会返回，必须自己设上限
            match tokio::time::timeout(INGEST_TIMEOUT, self.ingest(source)).await {
                Ok(result) => {
                    result?;
                }
                Err(_) => anyhow::bail!(
                    "ingest 超过 {}s 没有响应（Telegram 连接可能已经卡死）",
                    INGEST_TIMEOUT.as_secs()
                ),
            }
            self.fetch_pacer.mark();
            loop {
                let produced = self.run_window(source, transform).await?;
                if produced == 0 {
                    break;
                }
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
    let name = name.trim();
    // `me`：自己的收藏夹（Saved Messages）
    if name.eq_ignore_ascii_case("me") {
        let me = client.get_me().await?;
        return grammers_client::peer::Peer::User(me)
            .to_ref()
            .await
            .map_err(|e| anyhow!("{e}"))?
            .ok_or_else(|| anyhow!("拿不到自己的 peer 引用"));
    }
    // 纯数字：在对话框列表里按 id 找（私有群/无用户名群只能用这种方式）
    if let Ok(id) = name.parse::<i64>() {
        let mut dialogs = client.iter_dialogs();
        while let Some(d) = dialogs.next().await? {
            if d.peer.id().bare_id() != Some(id) {
                continue;
            }
            if let Some(r) = d.peer.to_ref().await.map_err(|e| anyhow!("{e}"))? {
                return Ok(r);
            }
        }
        return Err(anyhow!(
            "会话 {name} 不在当前账号的对话框列表里（未加入该会话，或 id 不对）"
        ));
    }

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

/// 纯发送：复用当前配置与会话，把一段纯文本发到指定会话。
/// 供外部命令（如 `wxphone --send`）调用，不经过窗口、游标和去重逻辑。
pub async fn send_plain(client: &Client, chat: &str, text: &str) -> Result<()> {
    let peer = resolve(client, chat).await?;
    client.send_message(peer, text).await?;
    Ok(())
}

pub fn peer_id(p: PeerRef) -> i64 {
    p.id.bare_id_unchecked()
}
