-- Streaming readers: local, a complete Worker20 task, or v21 --pipeline.
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'lume.memory.limit' = '4194304';

CREATE TABLE a(id BIGINT) WITH (
  'connector' = 'datagen', 'number-of-rows' = '12', 'rows-per-second' = '200'
);
CREATE TABLE b(id BIGINT) WITH (
  'connector' = 'datagen', 'number-of-rows' = '12', 'rows-per-second' = '200'
);

-- 6 even rows plus 4 multiples of three; duplicates across branches survive.
SELECT id, 1 AS src FROM a WHERE id % 2 = 0
UNION ALL
SELECT id, 2 AS src FROM b WHERE id % 3 = 0;
