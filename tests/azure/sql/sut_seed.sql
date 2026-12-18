-- Phase 4 SUT PostgreSQL seed script
CREATE TABLE IF NOT EXISTS customers (
    customer_id VARCHAR(16) PRIMARY KEY,
    full_name TEXT NOT NULL,
    email TEXT NOT NULL,
    tier VARCHAR(16) NOT NULL
);

CREATE TABLE IF NOT EXISTS inventory (
    sku VARCHAR(16) PRIMARY KEY,
    stock INT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    order_id SERIAL PRIMARY KEY,
    customer_id VARCHAR(16) NOT NULL,
    sku VARCHAR(16) NOT NULL,
    quantity INT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO customers (customer_id, full_name, email, tier)
SELECT
    lpad(g::text, 5, '0'),
    'Customer ' || g,
    'user' || g || '@example.com',
    CASE (g % 3) WHEN 0 THEN 'gold' WHEN 1 THEN 'silver' ELSE 'bronze' END
FROM generate_series(1, 100000) AS g
ON CONFLICT (customer_id) DO NOTHING;

INSERT INTO inventory (sku, stock)
SELECT 'SKU-' || lpad(g::text, 4, '0'), 1000
FROM generate_series(1, 1000) AS g
ON CONFLICT (sku) DO NOTHING;
