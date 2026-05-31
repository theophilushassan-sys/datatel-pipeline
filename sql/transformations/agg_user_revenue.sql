-- =============================================================================
-- transformations/agg_user_revenue.sql
-- -----------------------------------------------------------------------------
-- Per customer: total revenue, total transaction count.
--
-- Q2 NOTE: This summarises a customer's ENTIRE history, not just today.
-- It is a full rebuild from staging.stg_billing, which is the ACCUMULATED clean
-- store (each daily run only appends its window into staging). Because the
-- expensive raw dedup/cast already happened incrementally in staging, rebuilding
-- the aggregate is a cheap scan of clean data and is always correct — it can
-- never be "stale" or "double-counted" the way an additive delta-merge could be.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS marts;

DROP TABLE IF EXISTS marts.agg_user_revenue;
CREATE TABLE marts.agg_user_revenue AS
SELECT customer_id,
       SUM(amount)        AS total_revenue,
       COUNT(*)           AS total_transactions
FROM staging.stg_billing
GROUP BY customer_id;

ALTER TABLE marts.agg_user_revenue ADD PRIMARY KEY (customer_id);
