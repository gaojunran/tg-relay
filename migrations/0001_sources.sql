-- 每条源消息一行，记录处理进度
CREATE TABLE IF NOT EXISTS sources (
    chat_id   INTEGER NOT NULL,
    msg_id    INTEGER NOT NULL,
    msg_date  INTEGER NOT NULL,              -- unix 秒
    state     TEXT    NOT NULL,              -- new / processing / done / skipped / failed
    attempts  INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    updated   INTEGER NOT NULL,
    PRIMARY KEY (chat_id, msg_id)
);

CREATE INDEX IF NOT EXISTS idx_sources_state ON sources (chat_id, state);
