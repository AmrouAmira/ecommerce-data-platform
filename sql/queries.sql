-- =============================================================================
-- E-Commerce Data Platform - Analytical & Reconciliation Queries
-- =============================================================================

-- 1. Reconciliation: Cross-Mart Revenue Consistency Check
-- Verifies that total revenue in gold_daily_sales exactly matches gold_product_performance.
SELECT 
    'gold_daily_sales' AS source,
    SUM(revenue) AS total_revenue,
    SUM(order_count) AS total_orders
FROM gold_daily_sales
UNION ALL
SELECT 
    'gold_product_performance' AS source,
    SUM(revenue) AS total_revenue,
    SUM(quantity_sold) AS total_orders
FROM gold_product_performance;

-- 2. Top 10 Best-Selling Products by Revenue
SELECT 
    product_id,
    product_name,
    category,
    quantity_sold,
    revenue
FROM gold_product_performance
ORDER BY revenue DESC
LIMIT 10;

-- 3. Order Distribution by Status
SELECT 
    status,
    order_count,
    total_amount,
    ROUND((order_count * 100.0 / SUM(order_count) OVER ()), 2) AS pct_of_total_orders
FROM gold_order_status
ORDER BY order_count DESC;

-- 4. Monthly Revenue & Daily Average Trend
SELECT 
    TO_CHAR(date, 'YYYY-MM') AS sales_month,
    COUNT(date) AS active_days,
    SUM(order_count) AS total_orders,
    SUM(revenue) AS total_revenue,
    ROUND(SUM(revenue) / NULLIF(SUM(order_count), 0), 2) AS avg_revenue_per_order
FROM gold_daily_sales
GROUP BY TO_CHAR(date, 'YYYY-MM')
ORDER BY sales_month;

-- 5. Category Performance Summary
SELECT 
    COALESCE(category, 'Uncategorized') AS category,
    COUNT(product_id) AS product_count,
    SUM(quantity_sold) AS total_units_sold,
    SUM(revenue) AS total_revenue,
    ROUND(AVG(revenue), 2) AS avg_revenue_per_product
FROM gold_product_performance
GROUP BY category
ORDER BY total_revenue DESC;

