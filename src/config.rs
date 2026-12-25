//! 配置。既支持 TOML 文件，也支持环境变量覆盖。

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;

fn default_fetch_interval() -> u64 {
    300
}
fn default_window_size() -> usize {
    20
}
fn default_fetch_limit() -> usize {
    1000
}
fn default_send_batch() -> usize {
    200
}
fn default_max_attempts() -> u32 {
    5
}
fn default_flood_wait_cap() -> u64 {
    300
}
fn default_max_source_age() -> u64 {
    30 * 86400
}
fn default_db_path() -> String {
    "relay.sqlite3".into()
}

/// 起始游标策略：决定启动时从哪条源消息开始处理。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartFrom {
    /// 从最早一条开始，历史全部当作积压消化
    Oldest,
    /// 仅首次启动（库里没游标）跳到最新；之后从游标续，停机期间的消息仍会补
    NewestOnce,
    /// 每次启动都跳到最新，停机期间的消息永久丢弃
    NewestAlways,
    /// 由代码指定起点：`transform::custom_start()` 返回 unix 秒；
    /// 每次启动都把游标挪到该时刻之前（含）的最后一条消息，之后的积压照常补
    Custom,
}

fn default_start_from() -> StartFrom {
    StartFrom::Oldest
}

/// 一个监听源：从 `chat` 收消息，结果发到 `target_chat`。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    pub chat: String,
    pub target_chat: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Telegram 应用凭据（https://my.telegram.org）。环境变量 TG_API_ID / TG_API_HASH 优先；
    /// 两个都不给就启动失败。`api_hash` 只在交互式 `login` 时需要。
    #[serde(default)]
    pub api_id: Option<i32>,
    #[serde(default)]
    pub api_hash: Option<String>,

    /// 单源写法：源会话与目标会话。配了 `[[sources]]` 时这两个字段可以省略。
    #[serde(default)]
    pub source_chat: String,
    #[serde(default)]
    pub target_chat: String,

    /// 多源写法：每个源各自指定回复目标；为空时退回单源的 `source_chat` / `target_chat`
    #[serde(default)]
    pub sources: Vec<SourceConfig>,

    #[serde(default = "default_db_path")]
    pub db_path: String,

    /// 拉取节拍：每这么久拉一次源消息
    #[serde(default = "default_fetch_interval")]
    pub fetch_interval: u64,
    /// 发送节拍：每这么久发一条（跨窗口连续计时）；0 = 不限
    #[serde(default)]
    pub send_interval: u64,

    #[serde(default = "default_fetch_limit")]
    pub fetch_limit: usize,
    #[serde(default = "default_window_size")]
    pub window_size: usize,
    #[serde(default = "default_max_source_age")]
    pub max_source_age: u64,

    /// 起始游标策略，默认 oldest
    #[serde(default = "default_start_from")]
    pub start_from: StartFrom,

    /// 只打日志、不实际发消息（用于观察），默认关闭
    #[serde(default)]
    pub dry_run: bool,

    #[serde(default = "default_send_batch")]
    pub send_batch: usize,

    /// 出站幂等标记：每条消息前加一行随机 emoji，发送前回查认领。默认关闭。
    #[serde(default)]
    pub outbound_tag: bool,

    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_flood_wait_cap")]
    pub flood_wait_cap: u64,

    /// 按源会话（`[[sources]]` 里写的 chat 字符串）覆盖全局 `start_from`；没列到的源用全局值
    #[serde(default)]
    pub source_start_from: HashMap<String, StartFrom>,

    /// 系统通知（如查号失败）发到哪个会话；空 = 关闭。
    /// 支持 `me`（自己的收藏夹）、`@用户名`、数字 id。
    #[serde(default)]
    pub notify_chat: String,
}

impl Config {
    pub fn load(path: &str) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            anyhow::anyhow!(
                "读取配置文件 {path} 失败: {e}（用 --config 指定路径，或在配置所在目录运行）"
            )
        })?;
        let mut cfg: Self = toml::from_str(&text)?;
        // 相对路径相对配置文件解析：`--config /path/relay.toml` 在任意目录都能用，
        // 库和 session 也不会落到调用者的 cwd 里。
        let base = std::path::Path::new(path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty());
        if let Some(base) = base.filter(|_| !std::path::Path::new(&cfg.db_path).is_absolute()) {
            cfg.db_path = base.join(&cfg.db_path).to_string_lossy().into_owned();
        }
        Ok(cfg)
    }

    pub fn fetch_interval(&self) -> Duration {
        Duration::from_secs(self.fetch_interval)
    }
    pub fn send_interval(&self) -> Duration {
        Duration::from_secs(self.send_interval)
    }

    /// 某个源实际使用的起始游标策略
    pub fn start_from_for(&self, chat: &str) -> StartFrom {
        self.source_start_from
            .get(chat.trim())
            .copied()
            .unwrap_or(self.start_from)
    }

    /// 展开成「源会话 → 目标会话」列表：`[[sources]]` 优先，没有就用单源的
    /// `source_chat` / `target_chat`。
    pub fn source_targets(&self) -> anyhow::Result<Vec<(String, String)>> {
        let list: Vec<(String, String)> = if self.sources.is_empty() {
            vec![(self.source_chat.clone(), self.target_chat.clone())]
        } else {
            self.sources
                .iter()
                .map(|s| (s.chat.clone(), s.target_chat.clone()))
                .collect()
        };
        let mut seen = std::collections::HashSet::new();
        for (chat, target) in &list {
            if chat.trim().is_empty() {
                anyhow::bail!("每个源都要给出 chat（[[sources]] 或 source_chat）");
            }
            // dry_run 不发送，目标会话可以留空
            if !self.dry_run && target.trim().is_empty() {
                anyhow::bail!("源 {chat} 缺少 target_chat");
            }
            if !seen.insert(chat.trim().to_owned()) {
                anyhow::bail!("源会话 {chat} 出现了多次");
            }
        }
        Ok(list)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(extra: &str) -> Config {
        toml::from_str(&format!(
            "source_chat = \"@a\"\ntarget_chat = \"@b\"\n{extra}"
        ))
        .unwrap()
    }

    #[test]
    fn defaults_are_oldest_and_not_dry_run() {
        let cfg = parse("");
        assert_eq!(cfg.start_from, StartFrom::Oldest);
        assert!(!cfg.dry_run);
    }

    #[test]
    fn parses_start_from_values() {
        assert_eq!(
            parse("start_from = \"oldest\"").start_from,
            StartFrom::Oldest
        );
        assert_eq!(
            parse("start_from = \"newest_once\"").start_from,
            StartFrom::NewestOnce
        );
        assert_eq!(
            parse("start_from = \"newest_always\"").start_from,
            StartFrom::NewestAlways
        );
        assert_eq!(
            parse("start_from = \"custom\"").start_from,
            StartFrom::Custom
        );
        assert!(toml::from_str::<Config>(
            "source_chat = \"@a\"\ntarget_chat = \"@b\"\nstart_from = \"nope\""
        )
        .is_err());
    }

    #[test]
    fn dry_run_flag_parses() {
        assert!(parse("dry_run = true").dry_run);
    }

    #[test]
    fn sources_table_overrides_the_single_pair() {
        let cfg: Config = toml::from_str(
            "[[sources]]\nchat = \"@group\"\ntarget_chat = \"@group\"\n\n[[sources]]\nchat = \"@user\"\ntarget_chat = \"@user\"\n",
        )
        .unwrap();
        assert_eq!(
            cfg.source_targets().unwrap(),
            vec![
                ("@group".to_string(), "@group".to_string()),
                ("@user".to_string(), "@user".to_string()),
            ]
        );
    }

    #[test]
    fn single_pair_still_works_and_is_validated() {
        assert_eq!(
            parse("").source_targets().unwrap(),
            vec![("@a".to_string(), "@b".to_string())]
        );
        let dry: Config = toml::from_str("source_chat = \"@a\"\ndry_run = true\n").unwrap();
        assert!(dry.source_targets().is_ok());
        let no_target: Config = toml::from_str("source_chat = \"@a\"\n").unwrap();
        assert!(no_target.source_targets().is_err());
        let dup: Config = toml::from_str(
            "[[sources]]\nchat = \"@a\"\ntarget_chat = \"@a\"\n\n[[sources]]\nchat = \"@a\"\ntarget_chat = \"@b\"\n",
        )
        .unwrap();
        assert!(dup.source_targets().is_err());
    }

    #[test]
    fn per_source_start_from_overrides_global() {
        let cfg: Config = toml::from_str(
            "start_from = \"custom\"\n[[sources]]\nchat = \"@group\"\ntarget_chat = \"@group\"\n\n[[sources]]\nchat = \"@user\"\ntarget_chat = \"@user\"\n\n[source_start_from]\n\"@user\" = \"newest_once\"\n",
        )
        .unwrap();
        assert_eq!(cfg.start_from_for("@group"), StartFrom::Custom);
        assert_eq!(cfg.start_from_for("@user"), StartFrom::NewestOnce);
    }

    #[test]
    fn relative_db_path_is_resolved_against_the_config_dir() {
        let dir = std::env::temp_dir().join(format!("tg-relay-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("relay.toml");
        std::fs::write(&file, "source_chat = \"@a\"\ntarget_chat = \"@b\"\n").unwrap();

        let cfg = Config::load(file.to_str().unwrap()).unwrap();
        assert_eq!(cfg.db_path, dir.join("relay.sqlite3").to_string_lossy());

        std::fs::remove_dir_all(&dir).ok();
    }
}
