-- 转换函数的输出。一条源消息可以派生多条，所以独立成表。
CREATE TABLE IF NOT EXISTS outputs (
    out_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id       INTEGER NOT NULL,          -- 源会话
    window_key    INTEGER NOT NULL,          -- 产生它的窗口（= 窗口内最小 msg_id），仅用于排序
    seq           INTEGER NOT NULL,          -- 窗口内顺序
    text          TEXT    NOT NULL,
    tag           TEXT    NOT NULL,          -- 出站标记
    state         TEXT    NOT NULL,          -- pending / sent / failed
    target_msg_id INTEGER,
    attempts      INTEGER NOT NULL DEFAULT 0,
    last_error    TEXT,
    sent_at       INTEGER,
    updated       INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outputs_pending ON outputs (chat_id, state, window_key, seq);
