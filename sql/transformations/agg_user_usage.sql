-- =============================================================================
-- transformations/agg_user_usage.sql
-- -----------------------------------------------------------------------------
-- Per customer: total data consumed, average session duration (sec), session count.
-- Full rebuild from accumulated staging.stg_sessions (see Q2 note in revenue file).
-- =============================================================================

DROP TABLE IF EXISTS marts.agg_user_usage;
CREATE TABLE marts.agg_user_usage AS
SELECT customer_id,
       SUM(data_used_mb)                       AS total_data_used_mb,
       AVG(session_duration_sec)               AS avg_session_duration_sec,
       COUNT(*)                                AS total_sessions
FROM staging.stg_sessions
GROUP BY customer_id;

ALTER TABLE marts.agg_user_usage ADD PRIMARY KEY (customer_id);
