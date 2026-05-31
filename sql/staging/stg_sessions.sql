-- =============================================================================
-- staging/stg_sessions.sql
-- -----------------------------------------------------------------------------
--   * start_time / end_time text -> timestamptz
--   * NULL data_used_mb -> 0
--   * derived session_duration_sec = EXTRACT(EPOCH FROM end-start),
--       forced to 0 when end_time is NOT later than start_time (clock-sync errors)
--   * dedup session_id, keeping most recent (same deterministic approach as billing)
--
-- INCREMENTAL + IDEMPOTENT: delete-then-load on the bounded session_date window.
-- =============================================================================

CREATE TABLE IF NOT EXISTS staging.stg_sessions (
    session_id           TEXT        PRIMARY KEY,
    customer_id          TEXT        NOT NULL,
    start_ts             TIMESTAMPTZ NOT NULL,
    end_ts               TIMESTAMPTZ NOT NULL,
    data_used_mb         NUMERIC(14,2) NOT NULL DEFAULT 0,
    session_duration_sec INTEGER     NOT NULL DEFAULT 0,
    session_date         DATE        NOT NULL,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

DELETE FROM staging.stg_sessions
WHERE session_date >= DATE '{{ params.t_start or ds }}'
  AND session_date <  DATE '{{ params.t_end or next_ds }}';

INSERT INTO staging.stg_sessions
    (session_id, customer_id, start_ts, end_ts, data_used_mb,
     session_duration_sec, session_date)
SELECT session_id,
       customer_id,
       start_ts,
       end_ts,
       data_used_mb,
       CASE
         WHEN end_ts > start_ts
           THEN EXTRACT(EPOCH FROM (end_ts - start_ts))::int
         ELSE 0                                   -- end not later than start
       END AS session_duration_sec,
       session_date
FROM (
    SELECT s.session_id,
           s.customer_id,
           s.start_time::timestamptz             AS start_ts,
           s.end_time::timestamptz               AS end_ts,
           COALESCE(s.data_used_mb, 0)           AS data_used_mb,
           s.session_date::date                  AS session_date,
           ROW_NUMBER() OVER (
               PARTITION BY s.session_id
               ORDER BY s.start_time::timestamptz DESC, s.session_id
           ) AS rn
    FROM {{ params.source_schema }}.src_network_sessions AS s
    WHERE CAST(s.session_date AS DATE)
            >= DATE '{{ params.t_start or ds }}'
      AND CAST(s.session_date AS DATE)
            <  DATE '{{ params.t_end or next_ds }}'
      AND s.session_id  IS NOT NULL
      AND s.customer_id IS NOT NULL
) ranked
WHERE rn = 1;
