CREATE KEYSPACE IF NOT EXISTS evento_sut
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS evento_sut.orders (
    order_id text PRIMARY KEY,
    customer_id text,
    amount_cents int,
    status text
);
