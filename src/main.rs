mod config;
mod pacer;
mod relay;
mod store;
mod transform;

use anyhow::Result;
use clap::{Parser, Subcommand};
use grammers_client::Client;
use grammers_session::storages::MemorySession;
use grammers_session::Session;
use std::sync::Arc;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use crate::config::Config;
use crate::relay::Relay;

/// 一轮（含转换器）最多跑这么久：转换器批量查号是分钟级，给足余量。
const CYCLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20 * 60);
/// 连续这么多轮失败就退出，交给 systemd / launchd 重启出新连接。
const MAX_FAILURES: u32 = 3;

#[derive(Parser)]
#[command(name = "tg-relay", about = "Telegram 群消息流式中继")]
struct Cli {
    /// 配置文件路径
    #[arg(short, long, default_value = "relay.toml")]
    config: String,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// 首次登录：交互式输入手机号、验证码、（可选）2FA 密码
    Login,
    /// 常驻运行
    Run,
    /// 只跑一个生命周期
    Once,
    /// 发送一条纯文本到会话（默认用 relay.toml 的 target_chat）
    Send {
        /// 目标会话：@username、数字 id 或 me；省略时用 target_chat
        #[arg(long)]
        chat: Option<String>,
        /// 要发送的文本；省略时从 stdin 读取
        #[arg(long)]
        text: Option<String>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let cli = Cli::parse();
    let cfg = Config::load(&cli.config)?;
    let api_id = api_id(&cfg)?;

    // MemorySession + 退出时快照到文件：grammers-session 的 sqlite-storage 会内嵌一份
    // sqlite3，与 sqlx 的 bundled sqlite3 产生重复符号，链接失败。这里自己存 JSON。
    let session_path = session_path(&cfg);
    let session = Arc::new(load_session(&session_path).await);
    let pool = grammers_client::SenderPool::new(Arc::clone(&session), api_id);
    // runner 必须在后台跑，否则所有网络请求都会挂起。
    let _runner = tokio::spawn(pool.runner.run());
    let client = Client::new(pool.handle);

    let authorized = client.is_authorized().await?;

    match cli.cmd {
        // 纯发送：不进入窗口/游标逻辑，也不需要交互式登录（没有会话就直接报错，
        // 否则会和从 stdin 读消息正文抢输入）。
        Cmd::Send { chat, text } => {
            if !authorized {
                anyhow::bail!("未登录：先运行 `tg-relay login`");
            }
            let chat = match chat {
                Some(chat) => chat,
                None if cfg.target_chat.trim().is_empty() => {
                    anyhow::bail!("未指定 --chat，且 relay.toml 的 target_chat 为空");
                }
                None => cfg.target_chat.clone(),
            };
            let body = match text {
                Some(text) => text,
                None => read_stdin()?,
            };
            let body = body.trim_end();
            if body.is_empty() {
                anyhow::bail!("发送内容为空");
            }
            relay::send_plain(&client, &chat, body).await?;
            info!("已发送到 {chat}");
        }
        cmd => {
            if !authorized {
                info!("未登录，进入交互式登录");
                login_interactive(&client, &api_hash(&cfg)?).await?;
                save_session(&session, &session_path).await?;
            }
            match cmd {
                Cmd::Login => {
                    info!("已登录");
                }
                Cmd::Once => {
                    let mut relay = Relay::new(client, cfg).await?;
                    relay.store.recover().await?;
                    relay.align_start_cursor().await?;
                    let cycle = tokio::time::timeout(
                        CYCLE_TIMEOUT,
                        relay.run_cycle(&transform::transform_arc()),
                    )
                    .await;
                    match cycle {
                        Ok(result) => result?,
                        Err(_) => {
                            return Err(anyhow::anyhow!("一轮超过 {CYCLE_TIMEOUT:?} 没有结束"))
                        }
                    }
                }
                Cmd::Run => {
                    let mut relay = Relay::new(client, cfg).await?;
                    let recovered = relay.store.recover().await?;
                    if recovered > 0 {
                        info!("recovered {recovered} source(s) stuck in processing");
                    }
                    relay.align_start_cursor().await?;
                    let transform = transform::transform_arc();
                    // 节拍由 Relay 内部的拉取节拍器控制，这里只负责循环，
                    // 这样 `once` 与 `run` 共用同一套拉取节拍语义。
                    //
                    // 看门狗：Telegram 的 TCP 连接会静默死掉（收到 no ack、重传退避到分钟级），
                    // grammers 的请求没有超时，整轮就永远挂在 await 上。单轮超过上限就直接
                    // 退出，交给 systemd / launchd 重启出一条新连接。
                    let mut failures = 0u32;
                    loop {
                        match tokio::time::timeout(CYCLE_TIMEOUT, relay.run_cycle(&transform)).await
                        {
                            Ok(Ok(())) => failures = 0,
                            Ok(Err(e)) => {
                                failures += 1;
                                error!("cycle failed ({failures}/{MAX_FAILURES}): {e:#}");
                            }
                            Err(_) => {
                                error!(
                                    "一轮超过 {CYCLE_TIMEOUT:?} 没有结束（连接卡死？），退出让进程管理器重连"
                                );
                                std::process::exit(1);
                            }
                        }
                        if failures >= MAX_FAILURES {
                            error!("连续 {MAX_FAILURES} 轮失败，退出让进程管理器重连");
                            std::process::exit(1);
                        }
                    }
                }
                Cmd::Send { .. } => unreachable!(),
            }
        }
    }
    Ok(())
}

fn session_path(cfg: &Config) -> String {
    format!("{}-session.json", cfg.db_path)
}

/// 环境变量优先，其次 relay.toml；两边都没有就报能看懂的错误。
fn api_id(cfg: &Config) -> Result<i32> {
    match std::env::var("TG_API_ID") {
        Ok(v) => Ok(v.parse()?),
        Err(_) => cfg.api_id.ok_or_else(|| {
            anyhow::anyhow!("缺少 api_id：在 relay.toml 里写 api_id，或设置环境变量 TG_API_ID")
        }),
    }
}

fn api_hash(cfg: &Config) -> Result<String> {
    std::env::var("TG_API_HASH")
        .ok()
        .or_else(|| cfg.api_hash.clone())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "缺少 api_hash：在 relay.toml 里写 api_hash，或设置环境变量 TG_API_HASH"
            )
        })
}

#[derive(serde::Serialize, serde::Deserialize)]
struct SessionFile {
    home_dc: i32,
    dc_options: Vec<SessionDc>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct SessionDc {
    id: i32,
    ipv4: String,
    auth_key: Option<Vec<u8>>,
}

/// 把 session 的授权信息落盘。peer 缓存不存（重新解析即可，`resolve_username` 很便宜）。
async fn save_session(session: &MemorySession, path: &str) -> anyhow::Result<()> {
    use grammers_session::types::PeerId;
    let home_dc = session.home_dc_id()?;
    let mut dc_options = Vec::new();
    for dc_id in 1..=5 {
        if let Some(dc) = session.dc_option(dc_id)? {
            dc_options.push(SessionDc {
                id: dc.id,
                ipv4: dc.ipv4.ip().to_string(),
                auth_key: dc.auth_key.map(|k| k.to_vec()),
            });
        }
    }
    let _ = PeerId::self_user(); // 保持 import 有用；peer 缓存不持久化
    let file = SessionFile {
        home_dc,
        dc_options,
    };
    std::fs::write(path, serde_json::to_vec_pretty(&file)?)?;
    info!("session 已保存到 {path}");
    Ok(())
}

async fn load_session(path: &str) -> MemorySession {
    let data: Option<SessionFile> = std::fs::read(path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok());
    let session = MemorySession::default();
    let Some(data) = data else { return session };
    if session.set_home_dc_id(data.home_dc).await.is_err() {
        return MemorySession::default();
    }
    for dc in data.dc_options {
        use std::net::Ipv4Addr;
        let Ok(ipv4) = dc.ipv4.parse::<Ipv4Addr>() else {
            continue;
        };
        let opt = grammers_session::types::DcOption {
            id: dc.id,
            ipv4: std::net::SocketAddrV4::new(ipv4, 443),
            ipv6: std::net::SocketAddrV6::new(std::net::Ipv6Addr::UNSPECIFIED, 0, 0, 0),
            auth_key: dc.auth_key.and_then(|k| k.try_into().ok()),
        };
        let _ = session.set_dc_option(&opt).await;
    }
    session
}

async fn login_interactive(client: &Client, api_hash: &str) -> Result<()> {
    let phone = rprompt("手机号（含国家码，如 +8613800000000）: ")?;
    let token = client.request_login_code(&phone, api_hash).await?;
    let code = rprompt("验证码: ")?;
    match client.sign_in(&token, &code).await {
        Ok(_) => info!("登录成功"),
        Err(grammers_client::SignInError::PasswordRequired(pt)) => {
            let pwd = rprompt("两步验证密码: ")?;
            client.check_password(pt, pwd.trim().as_bytes()).await?;
            info!("登录成功（2FA）");
        }
        Err(e) => return Err(anyhow::anyhow!("登录失败: {e}")),
    }
    Ok(())
}

fn read_stdin() -> Result<String> {
    use std::io::Read;
    let mut buf = String::new();
    std::io::stdin().read_to_string(&mut buf)?;
    Ok(buf)
}

fn rprompt(label: &str) -> Result<String> {
    use std::io::{BufRead, Write};
    print!("{label}");
    std::io::stdout().flush()?;
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    Ok(line.trim().to_string())
}
