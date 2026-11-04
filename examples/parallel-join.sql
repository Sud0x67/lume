-- Submit to a Coordinator started with --batch-stages and v13 Workers.
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '4';
-- Lume resource setting; this is not a Flink configuration compatibility claim.
SET 'lume.memory.limit' = '4194304';

SELECT l.k AS left_k, r.k AS right_k
FROM (VALUES (1), (1), (2), (CAST(NULL AS INT))) AS l(k)
FULL JOIN (VALUES (1), (3), (CAST(NULL AS INT))) AS r(k)
  ON l.k = r.k
ORDER BY left_k, right_k;
