SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '1';
SET 'lume.memory.limit' = '4194304';

-- One physical producer, two readers. UNION ALL keeps duplicate rows.
WITH c(n) AS (VALUES (1), (1), (2))
SELECT n FROM c
UNION ALL SELECT n FROM c
ORDER BY n;
