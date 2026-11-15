-- =============================================================================
-- E-Commerce Data Platform - Gold Layer Relational Schema (PostgreSQL)
-- =============================================================================

DROP TABLE IF EXISTS gold_daily_sales CASCADE;
CREATE TABLE gold_daily_sales (
    date DATE PRIMARY KEY,
    order_count INTEGER NOT NULL,
    revenue NUMERIC(12, 2) NOT NULL
);

CREATE INDEX idx_daily_sales_date ON gold_daily_sales(date);

DROP TABLE IF EXISTS gold_product_performance CASCADE;
CREATE TABLE gold_product_performance (
    product_id VARCHAR(50) PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    category VARCHAR(100),
    quantity_sold INTEGER NOT NULL,
    revenue NUMERIC(12, 2) NOT NULL
);

CREATE INDEX idx_prod_perf_revenue ON gold_product_performance(revenue DESC);
CREATE INDEX idx_prod_perf_category ON gold_product_performance(category);

DROP TABLE IF EXISTS gold_order_status CASCADE;
CREATE TABLE gold_order_status (
    status VARCHAR(50) PRIMARY KEY,
    order_count INTEGER NOT NULL,
    total_amount NUMERIC(12, 2) NOT NULL
);

