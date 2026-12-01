-- 跨窗口的转换状态，与输出同事务提交
CREATE TABLE IF NOT EXISTS ctx (
    scope TEXT NOT NULL,
    key   TEXT NOT NULL,
    value TEXT NOT NULL,                     -- JSON
    PRIMARY KEY (scope, key)
);
