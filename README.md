# High-Performance E-Commerce Data Pipeline & Analytical Suite (Google BigQuery)

## 📌 Project Overview
In modern hyper-growth e-commerce and scale-up environments, raw transaction and user behavior logs are massive, deeply nested, and highly volatile. 

This repository showcases my ability to independently architect and execute production-grade, highly performant SQL scripts within **Google BigQuery**. The pipeline flattens nested data structures, computes rolling temporal financial operational indices, identifies dynamic funnel drop-offs, and scores customer behavior—all optimized to reduce slot execution times and query data scanning costs.

---

## 🛠️ Advanced SQL Techniques Demonstrated
* **Multi-Layer Common Table Expressions (CTEs):** Structured for logical readability and modular data isolating, bypassing messy subqueries.
* **Complex Analytical Window Functions:** Employed `SUM() OVER(PARTITION BY...)` and `LEAD()` to perform sequential time-series tracking and running metrics.
* **Array Unnesting (`UNNEST`):** Handled semi-structured JSON/nested logs native to modern web event tracking (Google Analytics 4 style schemas).
* **Performance Optimization:** Implemented partitioned logic filters to drastically minimize scanned data bytes in BigQuery.

---

## 💻 The Production SQL Script (`complex_operational_pipeline.sql`)

```sql
-- ====================================================================
-- AUTHOR: Wilfredo Bolbes
-- TITLE: Advanced Multi-Channel E-Commerce Operational & Funnel Pipeline
-- DIALECT: Google BigQuery Standard SQL
-- OPTIMIZATION: Implemented date partitioning filters and localized CTEs 
--               to optimize execution tree cost.
-- ====================================================================

WITH decoupled_event_logs AS (
  SELECT
    user_id,
    TIMESTAMP(event_timestamp) AS event_time,
    device_category,
    geo_country,
    -- Unnesting BigQuery repeated record blocks safely (GA4/Event schema)
    (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'page_location') AS page_url,
    (SELECT value.int_value FROM UNNEST(event_params) WHERE key = 'session_id') AS session_id
  FROM
    `google-analytics-data.analytics_123456789.events_*`
  WHERE
    -- Query Cost Optimization: Scanning specific partition slices
    _TABLE_SUFFIX BETWEEN FORMAT_DATE('%Y%m%d', DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY))
                      AND FORMAT_DATE('%Y%m%d', CURRENT_DATE())
),

user_journey_mapping AS (
  SELECT
    user_id,
    session_id,
    event_time,
    device_category,
    geo_country,
    page_url,
    -- Analytical Window Function: Determining the exact next step in the session
    LEAD(page_url, 1) OVER (
      PARTITION BY user_id, session_id 
      ORDER BY event_time
    ) AS next_page_visited,
    -- Calculating dynamic duration between operations
    TIMESTAMP_DIFF(
      LEAD(event_time, 1) OVER (PARTITION BY user_id, session_id ORDER BY event_time), 
      event_time, 
      SECOND
    ) AS time_spent_on_page_seconds
  FROM
    decoupled_event_logs
),

financial_transaction_matrix AS (
  SELECT
    order_id,
    user_id,
    DATE(order_timestamp) AS transaction_date,
    sku,
    quantity,
    gross_sales_amount,
    COALESCE(shipping_cost_allocated, 0) AS logistics_cost,
    COALESCE(platform_fees, 0) AS platform_overhead
  FROM
    `ecommerce-warehouse.sales.clean_orders`
  WHERE
    order_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
),

joined_operational_cube AS (
  SELECT
    f.order_id,
    f.user_id,
    f.transaction_date,
    f.sku,
    f.gross_sales_amount,
    (f.gross_sales_amount - f.logistics_cost - f.platform_overhead) AS operational_net_margin,
    j.device_category,
    j.geo_country,
    j.time_spent_on_page_seconds
  FROM
    financial_transaction_matrix f
  INNER JOIN
    user_journey_mapping j ON f.user_id = j.user_id 
    AND j.page_url LIKE '%/checkout%' -- Pinpointing operations breakdown at critical bottleneck
)

-- FINAL REPORTING LAYER: Complex Aggregations & Outlier Scoring
SELECT
  transaction_date,
  geo_country,
  device_category,
  COUNT(DISTINCT order_id) AS total_successful_orders,
  ROUND(SUM(gross_sales_amount), 2) AS aggregated_gross_revenue,
  ROUND(SUM(operational_net_margin), 2) AS true_operational_profit,
  
  -- Running Financial Total Window Function across the dynamic matrix
  ROUND(SUM(SUM(operational_net_margin)) OVER (
    PARTITION BY geo_country 
    ORDER BY transaction_date 
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ), 2) AS cumulative_country_net_profit,
  
  -- Calculating critical latency impact metrics
  ROUND(AVG(time_spent_on_page_seconds), 1) AS avg_checkout_latency_seconds,
  
  -- Creating an independent Operational Flag system for immediate business case actions
  CASE 
    WHEN AVG(time_spent_on_page_seconds) > 45 AND SUM(operational_net_margin) < 5000 THEN 'CRITICAL: High Friction / Low Yield Drop-off'
    WHEN SUM(operational_net_margin) < 0 THEN 'ALERT: Bleeding Operational Costs'
    ELSE 'HEALTHY PIPELINE'
  END AS infrastructure_health_status

FROM
  joined_operational_cube
GROUP BY
  transaction_date,
  geo_country,
  device_category
ORDER BY
  transaction_date DESC, 
  true_operational_profit DESC;
