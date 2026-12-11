-- 失败重试的退避时间点（unix 秒）：早于它之前 take_new 不会取这条
ALTER TABLE sources ADD COLUMN not_before INTEGER NOT NULL DEFAULT 0;
