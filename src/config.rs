//! 配置。既支持 TOML 文件，也支持环境变量覆盖。

use serde::{Deserialize, Serialize};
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
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Telegram 应用凭据（https://my.telegram.org）。环境变量 TG_API_ID / TG_API_HASH 优先；
    /// 两个都不给就启动失败。`api_hash` 只在交互式 `login` 时需要。
    #[serde(default)]
    pub api_id: Option<i32>,
    #[serde(default)]
    pub api_hash: Option<String>,

    pub source_chat: String,
    pub target_chat: String,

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
