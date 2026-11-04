-- The same relational query with bounded batch execution.
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '1';
SET 'lume.memory.limit' = '4194304';

CREATE TABLE a(id BIGINT) WITH (
  'connector' = 'datagen', 'number-of-rows' = '12', 'rows-per-second' = '200'
);
CREATE TABLE b(id BIGINT) WITH (
  'connector' = 'datagen', 'number-of-rows' = '12', 'rows-per-second' = '200'
);

SELECT id, 1 AS src FROM a WHERE id % 2 = 0
UNION ALL
SELECT id, 2 AS src FROM b WHERE id % 3 = 0;
