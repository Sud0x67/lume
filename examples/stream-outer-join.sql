SET 'execution.runtime-mode'='streaming';
SET 'lume.state.backend'='disk';
SET 'lume.memory.limit'='8388608';
SET 'execution.checkpointing.interval'='500 ms';
CREATE TABLE a(id BIGINT,k AS id%4) WITH(
  'connector'='datagen','number-of-rows'='20','rows-per-second'='20'
);
CREATE TABLE b(id BIGINT,k AS id%4) WITH(
  'connector'='datagen','number-of-rows'='20','rows-per-second'='10'
);
SELECT COALESCE(a.k,b.k) AS bucket,COUNT(*) AS n
FROM a FULL JOIN b ON a.k=b.k
GROUP BY COALESCE(a.k,b.k);
