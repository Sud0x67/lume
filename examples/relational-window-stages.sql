-- Submit to a Coordinator started with --batch-stages.
-- Event-time aliases and a UNION ALL feed the same window kernel in both modes.
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '4';
SET 'lume.memory.limit' = '4194304';
CREATE TABLE a(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0.125' SECOND)
WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='200');
CREATE TABLE b(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0.125' SECOND)
WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='200');
WITH c AS (
  SELECT id,ts AS event_time,1 AS src FROM a
  UNION ALL
  SELECT id,ts AS event_time,2 AS src FROM b
)
SELECT window_start,window_end,src,COUNT(*) AS n,SUM(id) AS total
FROM TABLE(TUMBLE(TABLE c,DESCRIPTOR(event_time),INTERVAL '10' SECOND))
GROUP BY window_start,window_end,src;
