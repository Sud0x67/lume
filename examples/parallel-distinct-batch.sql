SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '4';
SET 'lume.memory.limit' = '4194304';

SELECT DISTINCT n % 3 AS bucket
FROM (VALUES (1), (2), (3), (4), (5), (6), (7)) AS events(n)
ORDER BY bucket DESC
LIMIT 2;
