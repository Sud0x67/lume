SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '4';
SET 'lume.memory.limit' = '4194304';

SELECT k, a.k AS ak, b.k AS bk
FROM (VALUES (1), (2)) AS a(k)
FULL JOIN (VALUES (1), (3)) AS b(k) USING (k)
ORDER BY k;
