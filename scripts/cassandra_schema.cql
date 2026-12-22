CREATE KEYSPACE IF NOT EXISTS ecommerce 
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};

USE ecommerce;

CREATE TABLE IF NOT EXISTS user_interactions (
    user_id       UUID,
    event_ts      TIMESTAMP,
    event_id      UUID,
    product_id    UUID,
    session_id    UUID,
    event_type    TEXT,
    order_id      UUID,
    ingestion_ts  TIMESTAMP,
    PRIMARY KEY ((user_id), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC);

CREATE TABLE IF NOT EXISTS product_interactions (
    product_id    UUID,
    event_ts      TIMESTAMP,
    event_id      UUID,
    user_id       UUID,
    session_id    UUID,
    event_type    TEXT,
    order_id      UUID,
    ingestion_ts  TIMESTAMP,
    PRIMARY KEY ((product_id), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC);