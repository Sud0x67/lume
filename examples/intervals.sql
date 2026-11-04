SET 'execution.runtime-mode' = 'streaming';

CREATE TABLE events (
  id BIGINT,
  ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '0:00.125999' MINUTE TO SECOND
) WITH (
  'connector' = 'filesystem',
  'path' = 'examples/data/intervals.jsonl',
  'format' = 'json'
);

SELECT window_start, window_end, COUNT(*) AS n, AVG(id) AS mean_id
FROM TABLE(CUMULATE(
  TABLE events, DESCRIPTOR(ts),
  INTERVAL + '0.250' SECOND,
  INTERVAL '0 00:00:01.000000' DAY TO SECOND,
  INTERVAL - '0:00.125999' MINUTE TO SECOND
))
GROUP BY window_start, window_end;
