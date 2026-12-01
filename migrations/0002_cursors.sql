-- 游标：每个源会话一条，记录已成功处理到的最大 msg_id
CREATE TABLE IF NOT EXISTS cursors (
    chat_id INTEGER PRIMARY KEY,
    last_id INTEGER NOT NULL,
    updated INTEGER NOT NULL
);
