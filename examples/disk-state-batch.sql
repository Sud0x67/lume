SET 'execution.runtime-mode' = 'batch';
SET 'lume.state.backend' = 'disk';
SET 'lume.memory.limit' = '4194304';
SET 'lume.state.cache.bytes' = '262144';

CREATE TABLE input(id BIGINT, v BIGINT) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '40000',
    'rows-per-second' = '1000000'
);

CREATE TABLE output(id BIGINT, total BIGINT, n BIGINT) WITH (
    'connector' = 'filesystem',
    'path' = '.lume/disk-state-output',
    'format' = 'parquet'
);

INSERT INTO output SELECT id, SUM(v), COUNT(*) FROM input GROUP BY id;
