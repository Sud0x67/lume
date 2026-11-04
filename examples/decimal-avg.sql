SET 'execution.runtime-mode' = 'batch';

SELECT AVG(d) AS mean, COUNT(*) AS n
FROM (
  VALUES
    (CAST('-0.50' AS DECIMAL(10, 2))),
    (CAST('0.00' AS DECIMAL(10, 2))),
    (CAST('0.00' AS DECIMAL(10, 2)))
) AS amounts(d);
