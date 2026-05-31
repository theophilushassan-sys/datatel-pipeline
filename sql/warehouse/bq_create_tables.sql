-- =============================================================================
-- warehouse/bq_create_tables.sql   (runs in BIGQUERY, standard SQL)
-- -----------------------------------------------------------------------------
-- Final wide analytics table + the transient staging table the GCS load writes
-- into before the MERGE. Run-once / idempotent (CREATE IF NOT EXISTS).
--
-- Clustered by customer_id so the MERGE's ON customer_id key prunes efficiently.
-- No date partition on the final table (it is a current-state dimension, one row
-- per customer), which is the correct BigQuery modelling choice here.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS `{{ params.bq_project }}.{{ params.bq_dataset }}`
  OPTIONS (location = '{{ params.bq_location }}');

CREATE SCHEMA IF NOT EXISTS `{{ params.bq_project }}.{{ params.bq_staging_dataset }}`
  OPTIONS (location = '{{ params.bq_location }}');

CREATE TABLE IF NOT EXISTS
  `{{ params.bq_project }}.{{ params.bq_dataset }}.dw_user_analytics`
(
  customer_id              STRING  NOT NULL,
  customer_name            STRING,
  email                    STRING,
  country                  STRING,
  customer_since           TIMESTAMP,
  total_revenue            NUMERIC,
  total_transactions       INT64,
  total_data_used_mb       NUMERIC,
  avg_session_duration_sec NUMERIC,
  total_sessions           INT64,
  arpu                     NUMERIC,
  short_sessions           INT64,
  medium_sessions          INT64,
  long_sessions            INT64,
  avg_data_per_session_mb  NUMERIC,
  churn_risk               BOOL,
  updated_at               TIMESTAMP
)
CLUSTER BY customer_id;

-- Transient per-run staging table; the GCS load truncates+writes this each run.
CREATE TABLE IF NOT EXISTS
  `{{ params.bq_project }}.{{ params.bq_staging_dataset }}.stg_dw_user_analytics`
(
  customer_id              STRING  NOT NULL,
  customer_name            STRING,
  email                    STRING,
  country                  STRING,
  customer_since           TIMESTAMP,
  total_revenue            NUMERIC,
  total_transactions       INT64,
  total_data_used_mb       NUMERIC,
  avg_session_duration_sec NUMERIC,
  total_sessions           INT64,
  arpu                     NUMERIC,
  short_sessions           INT64,
  medium_sessions          INT64,
  long_sessions            INT64,
  avg_data_per_session_mb  NUMERIC,
  churn_risk               BOOL
)
CLUSTER BY customer_id;
