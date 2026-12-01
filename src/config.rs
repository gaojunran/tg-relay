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
fn default_true() -> bool {
    true
}
fn default_db_path() -> String {
    "relay.sqlite3".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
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
    #[serde(default = "default_true")]
    pub backfill: bool,

    #[serde(default = "default_send_batch")]
    pub send_batch: usize,

    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_flood_wait_cap")]
    pub flood_wait_cap: u64,
}

impl Config {
    pub fn load(path: &str) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("读取配置文件 {path} 失败: {e}"))?;
        let cfg: Self = toml::from_str(&text)?;
        Ok(cfg)
    }

    pub fn fetch_interval(&self) -> Duration {
        Duration::from_secs(self.fetch_interval)
    }
    pub fn send_interval(&self) -> Duration {
        Duration::from_secs(self.send_interval)
    }
}
