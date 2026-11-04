SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'lume.memory.limit' = '201326592';
SET 'lume.state.backend' = 'disk';
SET 'lume.state.cache.bytes' = '65536';

CREATE TABLE a (
  id BIGINT, k AS id % 4, v AS CAST(1 AS BIGINT)
) WITH (
  'connector' = 'kafka', 'topic' = 'lume_a',
  'properties.bootstrap.servers' = '127.0.0.1:9092',
  'properties.isolation.level' = 'read_committed',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);
CREATE TABLE b (
  id BIGINT, k AS id % 4, v AS CAST(1 AS BIGINT)
) WITH (
  'connector' = 'kafka', 'topic' = 'lume_b',
  'properties.bootstrap.servers' = '127.0.0.1:9092',
  'properties.isolation.level' = 'read_committed',
  'scan.startup.mode' = 'earliest-offset', 'format' = 'json'
);

WITH q AS (SELECT k, SUM(v) AS n FROM a GROUP BY k)
SELECT COALESCE(q.k, b.k) AS bucket, COUNT(*) AS n, SUM(q.n) AS total
FROM q FULL JOIN b ON q.k = b.k
GROUP BY COALESCE(q.k, b.k);
