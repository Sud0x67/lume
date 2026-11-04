-- Local: lume sql --file examples/union-batch.sql
-- Distributed: submit to a Coordinator using --batch-stages and v15 Workers.
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '1';
SET 'lume.memory.limit' = '4194304';

-- UNION removes duplicates across both branches before the global ORDER/LIMIT.
SELECT k AS n FROM (VALUES (1), (1), (3)) AS a(k)
UNION
SELECT k FROM (VALUES (2), (3), (4)) AS b(k)
ORDER BY n
LIMIT 3;
