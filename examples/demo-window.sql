-- 在 Lume Console 中直接运行。约 12 秒结束，产生 120 条订单。
-- 改成 batch 可比较同一份确定性输入的最终结果。
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'lume.memory.limit' = '67108864';
SET 'execution.checkpointing.interval' = '2 s';

DROP TABLE IF EXISTS demo_orders;
CREATE TABLE demo_orders (
  order_id BIGINT,
  user_id AS order_id % 3 + 1,
  amount AS CAST((order_id % 9 + 1) * 10 AS DECIMAL(18, 2)),
  event_time TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '120',
  'rows-per-second' = '10',
  'fields.order_id.start' = '1',
  'fields.order_id.end' = '120'
);

SELECT user_id, window_start, window_end,
       COUNT(*) AS order_count, SUM(amount) AS total_amount
FROM TABLE(TUMBLE(TABLE demo_orders, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
GROUP BY user_id, window_start, window_end;
