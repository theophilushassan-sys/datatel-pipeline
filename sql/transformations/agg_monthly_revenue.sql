-- =============================================================================
-- transformations/agg_monthly_revenue.sql
-- -----------------------------------------------------------------------------
-- Per customer, per calendar month: total revenue for that month.
-- month_start is the first day of the month (date_trunc), the Postgres idiom.
-- Feeds agg_arpu (distinct active months).
-- =============================================================================

DROP TABLE IF EXISTS marts.agg_monthly_revenue;
CREATE TABLE marts.agg_monthly_revenue AS
SELECT customer_id,
       date_trunc('month', transaction_ts)::date AS month_start,
       SUM(amount)                                AS monthly_revenue
FROM staging.stg_billing
GROUP BY customer_id, date_trunc('month', transaction_ts)::date;

ALTER TABLE marts.agg_monthly_revenue
    ADD PRIMARY KEY (customer_id, month_start);
