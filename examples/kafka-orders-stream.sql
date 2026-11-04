SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5 s';

CREATE TABLE orders (
    id BIGINT,
    amount DECIMAL(18, 2),
    ts TIMESTAMP(3),
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.isolation.level' = 'read_committed',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE revenue (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    total DECIMAL(38, 2)
) WITH (
    'connector' = 'kafka',
    'topic' = 'revenue',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'lume-revenue-stream',
    'lume.kafka.commit-marker-topic' = 'lume-commits'
);

INSERT INTO revenue
SELECT window_start, window_end, SUM(amount)
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end;
