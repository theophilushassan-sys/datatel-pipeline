-- =============================================================================
-- warehouse/bq_merge_dw.sql   (runs in BIGQUERY, standard SQL)
-- -----------------------------------------------------------------------------
-- WRITE STRATEGY (Q4 answer): MERGE (upsert) on customer_id.
--   * MATCHED  (returning customer) -> UPDATE the row with refreshed metrics.
--   * NOT MATCHED (new customer)     -> INSERT a fresh row.
-- This is idempotent: re-running with the same staging contents updates rows
-- in place and inserts nothing new, so the final table never gains duplicates.
--
-- WHY NOT A SIMPLE OVERWRITE (TRUNCATE + INSERT)?
--   Because the staging slice can be a PARTIAL view of the customer base when an
--   operator reprocesses only a historical window. A blind overwrite with that
--   partial set would DELETE every customer not present in the slice — wiping
--   real history. MERGE touches only the keys present and leaves the rest
--   intact, which is exactly what "handles new AND returning customers safely
--   on rerun" requires. (Here dw_source is full-base, but MERGE keeps the
--   pipeline correct even under partial/windowed reprocessing.)
-- =============================================================================

MERGE `{{ params.bq_project }}.{{ params.bq_dataset }}.dw_user_analytics` AS target
USING `{{ params.bq_project }}.{{ params.bq_staging_dataset }}.stg_dw_user_analytics` AS source
ON target.customer_id = source.customer_id

WHEN MATCHED THEN UPDATE SET
  customer_name            = source.customer_name,
  email                    = source.email,
  country                  = source.country,
  customer_since           = source.customer_since,
  total_revenue            = source.total_revenue,
  total_transactions       = source.total_transactions,
  total_data_used_mb       = source.total_data_used_mb,
  avg_session_duration_sec = source.avg_session_duration_sec,
  total_sessions           = source.total_sessions,
  arpu                     = source.arpu,
  short_sessions           = source.short_sessions,
  medium_sessions          = source.medium_sessions,
  long_sessions            = source.long_sessions,
  avg_data_per_session_mb  = source.avg_data_per_session_mb,
  churn_risk               = source.churn_risk,
  updated_at               = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN INSERT (
  customer_id, customer_name, email, country, customer_since,
  total_revenue, total_transactions, total_data_used_mb,
  avg_session_duration_sec, total_sessions, arpu,
  short_sessions, medium_sessions, long_sessions,
  avg_data_per_session_mb, churn_risk, updated_at
) VALUES (
  source.customer_id, source.customer_name, source.email, source.country,
  source.customer_since, source.total_revenue, source.total_transactions,
  source.total_data_used_mb, source.avg_session_duration_sec,
  source.total_sessions, source.arpu, source.short_sessions,
  source.medium_sessions, source.long_sessions,
  source.avg_data_per_session_mb, source.churn_risk, CURRENT_TIMESTAMP()
);
