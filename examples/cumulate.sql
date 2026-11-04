SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE orders (
  order_id BIGINT,
  user_id BIGINT,
  amount DECIMAL(18,2),
  event_time TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'filesystem',
  'path' = 'examples/data/orders.jsonl',
  'format' = 'json'
);

SELECT user_id, window_start, window_end,
       COUNT(*) AS orders_count, SUM(amount) AS total_amount,
       AVG(order_id) AS mean_order_id
FROM TABLE(CUMULATE(
  TABLE orders, DESCRIPTOR(event_time),
  INTERVAL '15' SECOND, INTERVAL '1' MINUTE
))
GROUP BY user_id, window_start, window_end;
