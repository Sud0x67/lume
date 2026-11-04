-- Submit to a Coordinator using --batch-stages --batch-broadcast.
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '4';
SET 'lume.memory.limit' = '4194304';

-- The duplicate right rows match in more than one left partition. Unmatched
-- right rows (including NULL) must appear exactly once after match reduction.
SELECT l.k AS left_k, r.k AS right_k
FROM (VALUES (3), (5)) AS l(k)
RIGHT JOIN (VALUES (2), (2), (4), (7), (CAST(NULL AS INT))) AS r(k)
  ON l.k > r.k
ORDER BY left_k, right_k;
