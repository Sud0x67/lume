SET 'execution.runtime-mode' = 'batch';
SET 'lume.memory.limit' = '4194304';

CREATE TABLE orders (
  order_id BIGINT,
  user_id BIGINT,
  amount DECIMAL(18,2),
  event_time TIMESTAMP(3)
) WITH (
  'connector' = 'filesystem',
  'path' = 'examples/data/orders.jsonl',
  'format' = 'json'
);

SELECT user_id, SUM(amount) AS total_amount
FROM orders
GROUP BY user_id
ORDER BY user_id;
