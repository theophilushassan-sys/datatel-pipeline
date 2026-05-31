-- =============================================================================
-- warehouse/build_dw_source.sql   (runs in POSTGRES)
-- -----------------------------------------------------------------------------
-- Assembles the full wide analytics row in Postgres so the DAG can export it to
-- GCS and MERGE it into BigQuery. stg_customers is the LEFT JOIN SPINE: every
-- customer appears exactly once even with no billing/session data, and every
-- metric COALESCEs to 0 (never NULL), per spec.
--
-- JOIN STRATEGY (deliverable justification):
--   The customer dimension drives the spine via LEFT JOINs to each aggregate.
--   Aggregates are pre-grouped to ONE row per customer, so no join fan-out is
--   possible and counts/sums cannot be inflated. We deliberately do NOT join the
--   raw event tables here — only the per-customer aggregates — which keeps the
--   final join 1:1 and the row count exactly = number of customers.
--
--   avg_data_per_session_mb is derived as total_data / total_sessions, guarded
--   with NULLIF so customers with zero sessions get 0, not a divide-by-zero.
--
-- CHURN_RISK (Q7 fix, materialised):
--   Rule: < min_sessions sessions AND < min_revenue revenue. BUT a customer who
--   registered recently would always trip that rule. We exclude anyone whose
--   tenure (now - customer_since) is below the grace period: brand-new users are
--   NEVER flagged. customer_since already exists in stg_customers — no new data
--   needed. Thresholds are injected from config via params.
-- =============================================================================

DROP TABLE IF EXISTS marts.dw_source;
CREATE TABLE marts.dw_source AS
SELECT
    c.customer_id,
    c.customer_name,
    c.email,
    c.country,
    c.customer_since,
    COALESCE(r.total_revenue, 0)::numeric(14,2)        AS total_revenue,
    COALESCE(r.total_transactions, 0)                  AS total_transactions,
    COALESCE(u.total_data_used_mb, 0)::numeric(14,2)   AS total_data_used_mb,
    COALESCE(u.avg_session_duration_sec, 0)::numeric(14,2) AS avg_session_duration_sec,
    COALESCE(u.total_sessions, 0)                      AS total_sessions,
    COALESCE(a.arpu, 0)::numeric(14,2)                 AS arpu,
    COALESCE(d.short_sessions, 0)                      AS short_sessions,
    COALESCE(d.medium_sessions, 0)                     AS medium_sessions,
    COALESCE(d.long_sessions, 0)                       AS long_sessions,
    COALESCE(
      u.total_data_used_mb / NULLIF(u.total_sessions, 0),
      0
    )::numeric(14,2)                                   AS avg_data_per_session_mb,
    -- Q7: churn flag with new-subscriber grace exclusion
    CASE
      WHEN c.customer_since
             > now() - (INTERVAL '1 day' * {{ params.tenure_grace_days }})
        THEN FALSE                                     -- too new to judge
      WHEN COALESCE(u.total_sessions, 0) < {{ params.churn_min_sessions }}
       AND COALESCE(r.total_revenue, 0) < {{ params.churn_min_revenue }}
        THEN TRUE
      ELSE FALSE
    END                                                AS churn_risk
FROM staging.stg_customers              AS c
LEFT JOIN marts.agg_user_revenue        AS r ON r.customer_id = c.customer_id
LEFT JOIN marts.agg_user_usage          AS u ON u.customer_id = c.customer_id
LEFT JOIN marts.agg_arpu                AS a ON a.customer_id = c.customer_id
LEFT JOIN marts.agg_session_distribution AS d ON d.customer_id = c.customer_id;
