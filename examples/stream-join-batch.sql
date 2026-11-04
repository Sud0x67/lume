-- The same finite relation uses bounded batch Join.
SET 'execution.runtime-mode' = 'batch';
SET 'lume.state.backend' = 'disk';
SET 'lume.memory.limit' = '4194304';
CREATE TABLE a(id BIGINT,k AS id%4)
WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='100');
CREATE TABLE b(id BIGINT,k AS id%4)
WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='100');
SELECT a.id AS left_id,b.id AS right_id FROM a JOIN b ON a.k=b.k;
