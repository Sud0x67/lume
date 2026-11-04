SET 'execution.runtime-mode' = 'batch';

SELECT COALESCE(orders.customer_id, customers.id) AS customer_id,
       orders.amount,
       customers.name
FROM (VALUES (1, 10.00), (1, 20.00), (2, 7.00)) AS orders(customer_id, amount)
FULL JOIN (VALUES (1, 'Alice'), (3, 'Carol')) AS customers(id, name)
  ON orders.customer_id = customers.id
ORDER BY customer_id, amount;
