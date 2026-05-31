-- =============================================================================
-- transformations/agg_arpu.sql
-- -----------------------------------------------------------------------------
-- ARPU per customer = total_revenue / number of DISTINCT calendar months in
-- which the customer had >= 1 transaction.
--
-- DIVISION RISK (deliverable justification):
--   A customer with NO transactions has zero distinct active months -> the
--   denominator is 0 -> raw division raises "division by zero" and aborts the
--   whole pipeline. We guard with NULLIF(distinct_months, 0): when the count is
--   0, NULLIF returns NULL, and "x / NULL" yields NULL (not an error). We then
--   COALESCE that NULL to 0, so a customer with no transactions gets arpu = 0
--   rather than crashing the run or showing a misleading value. This is chosen
--   over a CASE WHEN because NULLIF is the minimal, intention-revealing idiom
--   and keeps the arithmetic in one expression.
--
-- We LEFT JOIN from stg_customers so EVERY customer gets a row, including those
-- with no billing history at all (arpu = 0).
-- =============================================================================

DROP TABLE IF EXISTS marts.agg_arpu;
CREATE TABLE marts.agg_arpu AS
WITH per_customer AS (
    SELECT customer_id,
           SUM(monthly_revenue)              AS total_revenue,
           COUNT(DISTINCT month_start)       AS active_months
    FROM marts.agg_monthly_revenue
    GROUP BY customer_id
)
SELECT c.customer_id,
       COALESCE(
         pc.total_revenue / NULLIF(pc.active_months, 0),
         0
       )::numeric(14,2)                      AS arpu
FROM staging.stg_customers AS c
LEFT JOIN per_customer AS pc
       ON pc.customer_id = c.customer_id;

ALTER TABLE marts.agg_arpu ADD PRIMARY KEY (customer_id);
