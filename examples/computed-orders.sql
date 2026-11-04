SET 'execution.runtime-mode' = 'streaming';
SET 'lume.memory.limit' = '4194304';

CREATE TABLE orders (
  ts AS CAST(event_time AS TIMESTAMP(3)),
  order_id BIGINT,
  user_id BIGINT,
  amount DECIMAL(18,2),
  gross AS amount * 2,
  event_time STRING,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'filesystem',
  'path' = 'examples/data/orders.jsonl',
  'format' = 'json'
);

SELECT user_id, window_start, window_end, SUM(gross) AS total_amount
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY user_id, window_start, window_end;
