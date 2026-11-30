-- 持续运行，直到在 Console 中停止或取消。
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'lume.memory.limit' = '67108864';
SET 'execution.checkpointing.interval' = '2 s';

DROP TABLE IF EXISTS live_orders;
CREATE TABLE live_orders (
  order_id BIGINT,
  user_id AS order_id % 3 + 1,
  amount AS CAST((order_id % 9 + 1) * 10 AS DECIMAL(18, 2))
) WITH (
  'connector' = 'datagen',
  'rows-per-second' = '10'
);

SELECT user_id, COUNT(*) AS order_count, SUM(amount) AS total_amount
FROM live_orders
GROUP BY user_id;
