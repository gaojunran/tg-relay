//! 持久化层：sqlx(SQLite) 之上的游标、源消息状态、输出队列、跨窗口状态。

use anyhow::{Context, Result};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Pool, Sqlite};
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// 失败重试的退避：1 分钟起，逐次翻倍，封顶 30 分钟。
fn retry_delay(attempts: i64) -> i64 {
    (60 << (attempts.clamp(1, 10) - 1)).min(30 * 60)
}

#[derive(Debug, Clone)]
pub struct Store {
    pub pool: Pool<Sqlite>,
}

/// 一条待处理的源消息
#[derive(Debug, Clone)]
pub struct SourceRow {
    #[allow(dead_code)]
    pub chat_id: i64,
    pub msg_id: i64,
    pub msg_date: i64,
}

/// 一条待发送的输出
#[derive(Debug, Clone)]
pub struct OutputRow {
    pub out_id: i64,
    #[allow(dead_code)]
    pub chat_id: i64,
    #[allow(dead_code)]
    pub window_key: i64,
    #[allow(dead_code)]
    pub seq: i64,
    pub text: String,
    pub tag: String,
    #[allow(dead_code)]
    pub attempts: i64,
}

impl<'r> sqlx::FromRow<'r, sqlx::sqlite::SqliteRow> for SourceRow {
    fn from_row(row: &'r sqlx::sqlite::SqliteRow) -> Result<Self, sqlx::Error> {
        use sqlx::Row;
        Ok(Self {
            chat_id: row.try_get("chat_id")?,
            msg_id: row.try_get("msg_id")?,
            msg_date: row.try_get("msg_date")?,
        })
    }
}

impl<'r> sqlx::FromRow<'r, sqlx::sqlite::SqliteRow> for OutputRow {
    fn from_row(row: &'r sqlx::sqlite::SqliteRow) -> Result<Self, sqlx::Error> {
        use sqlx::Row;
        Ok(Self {
            out_id: row.try_get("out_id")?,
            chat_id: row.try_get("chat_id")?,
            window_key: row.try_get("window_key")?,
            seq: row.try_get("seq")?,
            text: row.try_get("text")?,
            tag: row.try_get("tag")?,
            attempts: row.try_get("attempts")?,
        })
    }
}

impl Store {
    pub async fn open(db_path: &str) -> Result<Self> {
        let opts = SqliteConnectOptions::from_str(&format!("sqlite://{db_path}"))?
            .create_if_missing(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Full)
            .busy_timeout(std::time::Duration::from_secs(10));
        let pool = SqlitePoolOptions::new()
            .max_connections(1) // 单进程串行写，避免锁竞争
            .connect_with(opts)
            .await
            .context("打开 sqlite 失败")?;
        sqlx::migrate!("./migrations").run(&pool).await?;
        Ok(Self { pool })
    }

    // ── 游标 ──────────────────────────────────────────────
    pub async fn cursor(&self, chat_id: i64) -> Result<i64> {
        let row: Option<(i64,)> = sqlx::query_as("SELECT last_id FROM cursors WHERE chat_id = ?")
            .bind(chat_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|r| r.0).unwrap_or(0))
    }

    pub async fn set_cursor(&self, chat_id: i64, msg_id: i64) -> Result<()> {
        sqlx::query(
            "INSERT INTO cursors (chat_id, last_id, updated) VALUES (?, ?, ?)
             ON CONFLICT(chat_id) DO UPDATE SET last_id = excluded.last_id, updated = excluded.updated",
        )
        .bind(chat_id).bind(msg_id).bind(now())
        .execute(&self.pool).await?;
        Ok(())
    }

    /// 有未处理完的源消息时把游标退回去，否则这些消息再也不会被拉出来。
    pub async fn rewind_cursor_if_needed(&self, chat_id: i64) -> Result<Option<i64>> {
        // 没有待处理行时 MIN() 返回 NULL。必须用 Option 接：NULL 被当作 0 解码时，
        // 游标会被退回 -1，把「不补历史」直接废掉。
        let row: Option<(Option<i64>,)> =
            sqlx::query_as("SELECT MIN(msg_id) FROM sources WHERE chat_id = ? AND state = 'new'")
                .bind(chat_id)
                .fetch_optional(&self.pool)
                .await?;
        let Some((Some(lo),)) = row else {
            return Ok(None);
        };
        sqlx::query("UPDATE cursors SET last_id = ? WHERE chat_id = ? AND last_id > ?")
            .bind(lo - 1)
            .bind(chat_id)
            .bind(lo - 1)
            .execute(&self.pool)
            .await?;
        Ok(Some(lo))
    }

    // ── 源消息 ────────────────────────────────────────────
    /// 入队一条源消息；返回是否真的新插入（`INSERT OR IGNORE` 命中旧行时为 false）。
    pub async fn enqueue_source(&self, chat_id: i64, msg_id: i64, msg_date: i64) -> Result<bool> {
        let r = sqlx::query(
            "INSERT OR IGNORE INTO sources (chat_id, msg_id, msg_date, state, updated)
             VALUES (?, ?, ?, 'new', ?)",
        )
        .bind(chat_id)
        .bind(msg_id)
        .bind(msg_date)
        .bind(now())
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected() > 0)
    }

    pub async fn take_new(&self, chat_id: i64, limit: usize) -> Result<Vec<SourceRow>> {
        let rows = sqlx::query_as::<_, SourceRow>(
            "SELECT chat_id, msg_id, msg_date FROM sources
             WHERE chat_id = ? AND state = 'new' AND not_before <= ?
             ORDER BY msg_id LIMIT ?",
        )
        .bind(chat_id)
        .bind(now())
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn set_source_state(&self, chat_id: i64, ids: &[i64], state: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for id in ids {
            sqlx::query(
                "UPDATE sources SET state = ?, updated = ? WHERE chat_id = ? AND msg_id = ?",
            )
            .bind(state)
            .bind(now())
            .bind(chat_id)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// 转换失败：累加次数，超过上限就停在 failed，否则退回 new 并在退避后重试。
    /// 返回本次达到上限（终态 failed）的条数。
    pub async fn bump_failed_sources(
        &self,
        chat_id: i64,
        ids: &[i64],
        error: &str,
        max_attempts: u32,
    ) -> Result<u32> {
        let mut tx = self.pool.begin().await?;
        let mut terminal = 0u32;
        for id in ids {
            let row: Option<(i64,)> =
                sqlx::query_as("SELECT attempts FROM sources WHERE chat_id = ? AND msg_id = ?")
                    .bind(chat_id)
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await?;
            let attempts = row.map(|r| r.0).unwrap_or(0) + 1;
            let failed = attempts >= max_attempts as i64;
            let state = if failed { "failed" } else { "new" };
            let not_before = if failed {
                0
            } else {
                now() + retry_delay(attempts)
            };
            sqlx::query(
                "UPDATE sources SET state = ?, attempts = ?, last_error = ?, not_before = ?, updated = ?
                 WHERE chat_id = ? AND msg_id = ?",
            )
            .bind(state)
            .bind(attempts)
            .bind(error)
            .bind(not_before)
            .bind(now())
            .bind(chat_id)
            .bind(id)
            .execute(&mut *tx)
            .await?;
            if failed {
                terminal += 1;
            }
        }
        tx.commit().await?;
        Ok(terminal)
    }

    /// 启动时把上次异常退出留下的中间状态退回重做。
    pub async fn recover(&self) -> Result<u64> {
        let r =
            sqlx::query("UPDATE sources SET state = 'new', updated = ? WHERE state = 'processing'")
                .bind(now())
                .execute(&self.pool)
                .await?;
        Ok(r.rows_affected())
    }

    // ── 输出 ──────────────────────────────────────────────
    pub async fn next_seq(&self, chat_id: i64, window_key: i64) -> Result<i64> {
        let row: Option<(i64,)> = sqlx::query_as(
            "SELECT COALESCE(MAX(seq), -1) + 1 FROM outputs WHERE chat_id = ? AND window_key = ?",
        )
        .bind(chat_id)
        .bind(window_key)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| r.0).unwrap_or(0))
    }

    pub async fn add_output(
        &self,
        chat_id: i64,
        window_key: i64,
        seq: i64,
        text: &str,
        tag: &str,
    ) -> Result<i64> {
        let r = sqlx::query(
            "INSERT INTO outputs (chat_id, window_key, seq, text, tag, state, updated)
             VALUES (?, ?, ?, ?, ?, 'pending', ?)",
        )
        .bind(chat_id)
        .bind(window_key)
        .bind(seq)
        .bind(text)
        .bind(tag)
        .bind(now())
        .execute(&self.pool)
        .await?;
        Ok(r.last_insert_rowid())
    }

    pub async fn take_unsent(&self, chat_id: i64, limit: usize) -> Result<Vec<OutputRow>> {
        let rows = sqlx::query_as::<_, OutputRow>(
            "SELECT out_id, chat_id, window_key, seq, text, tag, attempts FROM outputs
             WHERE chat_id = ? AND state = 'pending' ORDER BY window_key, seq LIMIT ?",
        )
        .bind(chat_id)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn mark_sent(&self, out_id: i64, target_msg_id: Option<i64>) -> Result<()> {
        sqlx::query(
            "UPDATE outputs SET state = 'sent', target_msg_id = ?, sent_at = ?, updated = ?
             WHERE out_id = ?",
        )
        .bind(target_msg_id)
        .bind(now())
        .bind(now())
        .bind(out_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn bump_failed_output(
        &self,
        out_id: i64,
        error: &str,
        max_attempts: u32,
    ) -> Result<&'static str> {
        let row: Option<(i64,)> = sqlx::query_as("SELECT attempts FROM outputs WHERE out_id = ?")
            .bind(out_id)
            .fetch_one(&self.pool)
            .await
            .ok();
        let attempts = row.map(|r| r.0).unwrap_or(0) + 1;
        let state = if attempts >= max_attempts as i64 {
            "failed"
        } else {
            "pending"
        };
        sqlx::query(
            "UPDATE outputs SET state = ?, attempts = ?, last_error = ?, updated = ? WHERE out_id = ?",
        )
        .bind(state).bind(attempts).bind(error).bind(now()).bind(out_id)
        .execute(&self.pool).await?;
        Ok(state)
    }

    pub async fn any_unsent(&self, chat_id: i64) -> Result<bool> {
        let row: Option<(i64,)> =
            sqlx::query_as("SELECT 1 FROM outputs WHERE chat_id = ? AND state = 'pending' LIMIT 1")
                .bind(chat_id)
                .fetch_one(&self.pool)
                .await
                .ok();
        Ok(row.is_some())
    }

    // ── 跨窗口状态 ────────────────────────────────────────
    pub async fn load_ctx(&self, scope: &str) -> Result<std::collections::HashMap<String, String>> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT key, value FROM ctx WHERE scope = ?")
                .bind(scope)
                .fetch_all(&self.pool)
                .await?;
        Ok(rows.into_iter().collect())
    }

    pub async fn save_ctx(&self, scope: &str, values: &[(String, String)]) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for (k, v) in values {
            sqlx::query(
                "INSERT INTO ctx (scope, key, value) VALUES (?, ?, ?)
                 ON CONFLICT(scope, key) DO UPDATE SET value = excluded.value",
            )
            .bind(scope)
            .bind(k)
            .bind(v)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_delay_grows_then_caps() {
        assert_eq!(retry_delay(1), 60);
        assert_eq!(retry_delay(2), 120);
        assert_eq!(retry_delay(5), 960);
        assert_eq!(retry_delay(6), 1800);
        assert_eq!(retry_delay(1000), 1800);
    }

    /// 回归：失败退避期间取不出该行，次数到上限后停在 failed。
    #[tokio::test]
    async fn failed_source_backs_off_then_stops() {
        let path =
            std::env::temp_dir().join(format!("tg-relay-retry-{}.sqlite3", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let store = Store::open(path.to_str().unwrap()).await.unwrap();
        store.enqueue_source(1, 10, 100).await.unwrap();

        // 第一次失败：退回 new 但未到退避时间，取不出来
        assert_eq!(
            store
                .bump_failed_sources(1, &[10], "boom", 3)
                .await
                .unwrap(),
            0
        );
        assert!(store.take_new(1, 10).await.unwrap().is_empty());

        // 到点后可以重试
        sqlx::query("UPDATE sources SET not_before = 0")
            .execute(&store.pool)
            .await
            .unwrap();
        assert_eq!(store.take_new(1, 10).await.unwrap().len(), 1);

        // 第 3 次失败达到上限，停在 failed
        store
            .bump_failed_sources(1, &[10], "boom", 3)
            .await
            .unwrap();
        assert_eq!(
            store
                .bump_failed_sources(1, &[10], "boom", 3)
                .await
                .unwrap(),
            1
        );
        let row: (String, i64) =
            sqlx::query_as("SELECT state, attempts FROM sources WHERE msg_id = 10")
                .fetch_one(&store.pool)
                .await
                .unwrap();
        assert_eq!(row.0, "failed");
        assert_eq!(row.1, 3);
        assert!(store.take_new(1, 10).await.unwrap().is_empty());

        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    /// 回归：没有待处理源消息时，`MIN(msg_id)` 是 NULL，游标不能被退回到 -1。
    #[tokio::test]
    async fn rewind_ignores_empty_sources() {
        let path =
            std::env::temp_dir().join(format!("tg-relay-rewind-{}.sqlite3", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let store = Store::open(path.to_str().unwrap()).await.unwrap();

        store.set_cursor(1, 100).await.unwrap();
        assert_eq!(store.rewind_cursor_if_needed(1).await.unwrap(), None);
        assert_eq!(store.cursor(1).await.unwrap(), 100);

        drop(store);
        let _ = std::fs::remove_file(&path);
    }
}
