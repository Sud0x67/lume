SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '1';
SET 'lume.memory.limit' = '4194304';

WITH candidates(n) AS (
    VALUES (1), (1), (2), (3)
), unique_candidates AS (
    SELECT DISTINCT n FROM candidates
)
SELECT n FROM unique_candidates
UNION SELECT 4
ORDER BY n
LIMIT 3;
