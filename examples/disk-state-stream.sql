SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5 s';
SET 'lume.state.backend' = 'disk';
SET 'lume.memory.limit' = '4194304';
SET 'lume.state.cache.bytes' = '262144';

-- 有限演示输入；运行期间可在 Console 保存并停止，再从保存点继续。
CREATE TABLE counter(v BIGINT) WITH (
    'connector' = 'datagen',
    'number-of-rows' = '1000',
    'rows-per-second' = '40'
);

SELECT COUNT(DISTINCT v) AS n, SUM(v) AS total FROM counter;
