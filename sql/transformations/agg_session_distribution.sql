-- =============================================================================
-- transformations/agg_session_distribution.sql
-- -----------------------------------------------------------------------------
-- Per customer: count of short, medium, long sessions (pivot of session_buckets).
-- =============================================================================

DROP TABLE IF EXISTS marts.agg_session_distribution;
CREATE TABLE marts.agg_session_distribution AS
SELECT customer_id,
       COUNT(*) FILTER (WHERE bucket = 'short')  AS short_sessions,
       COUNT(*) FILTER (WHERE bucket = 'medium') AS medium_sessions,
       COUNT(*) FILTER (WHERE bucket = 'long')   AS long_sessions
FROM marts.session_buckets
GROUP BY customer_id;

ALTER TABLE marts.agg_session_distribution ADD PRIMARY KEY (customer_id);
