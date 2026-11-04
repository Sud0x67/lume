SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '4';
SET 'lume.memory.limit' = '4194304';
SET 'lume.state.backend' = 'disk';
SET 'lume.state.cache.bytes' = '1048576';

CREATE TABLE events (
    id BIGINT,
    k BIGINT,
    bucket AS k % 8,
    payload STRING,
    amount AS CAST('0.10' AS DECIMAL(18, 2))
) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '8192',
    'rows-per-second' = '100000',
    'fields.k.start' = '1',
    'fields.k.end' = '32'
);

SELECT bucket, COUNT(*) AS n, SUM(amount) AS total
FROM events
GROUP BY bucket
ORDER BY bucket;
