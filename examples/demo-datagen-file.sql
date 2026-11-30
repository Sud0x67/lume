-- 约 10 秒生成 100 条订单，分批提交到本地 JSON Lines 文件。
-- 删除 number-of-rows 配置即可持续运行；通过 Checkpoint 定期发布文件。
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'lume.memory.limit' = '67108864';
SET 'execution.checkpointing.interval' = '2 s';

DROP TABLE IF EXISTS file_orders_source;
DROP TABLE IF EXISTS file_orders_sink;

CREATE TABLE file_orders_source (
  order_id BIGINT,
  user_id AS order_id % 3 + 1,
  amount AS CAST((order_id % 9 + 1) * 10 AS DECIMAL(18, 2)),
  event_time TIMESTAMP(3)
) WITH (
  'connector' = 'datagen',
  'rows-per-second' = '10',
  'number-of-rows' = '100'
);

CREATE TABLE file_orders_sink (
  order_id BIGINT,
  user_id BIGINT,
  amount DECIMAL(18, 2),
  event_time TIMESTAMP(3)
) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///home/bobo/code/lume/.lume/demo-file-output/',
  'format' = 'json'
);

INSERT INTO file_orders_sink
SELECT order_id, user_id, amount, event_time
FROM file_orders_source;
