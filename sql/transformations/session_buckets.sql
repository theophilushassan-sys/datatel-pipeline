-- =============================================================================
-- transformations/session_buckets.sql
-- -----------------------------------------------------------------------------
-- Classify EVERY session by duration:
--   short  : < 60 s
--   medium : 60–299 s   (>= 60 and < 300)
--   long   : >= 300 s
-- One row per session; feeds agg_session_distribution.
-- =============================================================================

DROP TABLE IF EXISTS marts.session_buckets;
CREATE TABLE marts.session_buckets AS
SELECT session_id,
       customer_id,
       session_duration_sec,
       CASE
         WHEN session_duration_sec < 60  THEN 'short'
         WHEN session_duration_sec < 300 THEN 'medium'
         ELSE 'long'
       END AS bucket
FROM staging.stg_sessions;

ALTER TABLE marts.session_buckets ADD PRIMARY KEY (session_id);
