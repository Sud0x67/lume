-- Two append inputs keep independent keyed state in one Compute.
SET 'execution.runtime-mode' = 'streaming';
SET 'lume.state.backend' = 'disk';
SET 'lume.memory.limit' = '4194304';
CREATE TABLE a(id BIGINT,k AS id%4)
WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='100');
CREATE TABLE b(id BIGINT,k AS id%4)
WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='100');
SELECT a.id AS left_id,b.id AS right_id FROM a JOIN b ON a.k=b.k;
