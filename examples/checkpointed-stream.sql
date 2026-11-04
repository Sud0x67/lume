SET 'execution.runtime-mode'='streaming';
SET 'execution.checkpointing.interval'='1 s';
CREATE TABLE events (
  user_id BIGINT,
  amount DECIMAL(18,2),
  event_time TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector'='datagen',
  'rows-per-second'='20',
  'fields.user_id.start'='1',
  'fields.user_id.end'='3'
);
CREATE TABLE revenue (
  user_id BIGINT,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  total_amount DECIMAL(38,2)
) WITH (
  'connector'='filesystem',
  'path'='.lume/revenue',
  'format'='parquet'
);
INSERT INTO revenue
SELECT user_id,window_start,window_end,SUM(amount)
FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(event_time),INTERVAL '1' MINUTE))
GROUP BY user_id,window_start,window_end;
