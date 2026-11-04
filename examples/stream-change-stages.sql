-- Use a Coordinator started with --change-stages and sufficient Worker slots.
-- Remove number-of-rows from both tables for a continuously running job.
SET 'execution.runtime-mode' = 'streaming';
SET 'lume.state.backend' = 'disk';
SET 'lume.memory.limit' = '8388608';
SET 'execution.checkpointing.interval' = '1000 ms';
CREATE TABLE a (
  id BIGINT,
  k AS id % 4,
  v AS CAST(1 AS BIGINT)
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '48',
  'rows-per-second' = '8'
);
CREATE TABLE b (
  id BIGINT,
  k AS id % 4,
  v AS CAST(1 AS BIGINT)
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '48',
  'rows-per-second' = '8'
);
WITH q AS (
  SELECT k, SUM(v) AS n FROM a GROUP BY k
)
SELECT COALESCE(q.k, b.k) AS k, COUNT(*) AS n, SUM(q.n) AS total
FROM q FULL JOIN b ON q.k = b.k
GROUP BY COALESCE(q.k, b.k);
