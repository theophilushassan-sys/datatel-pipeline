-- =============================================================================
-- quality_checks/check_sessions.sql   (SOURCE = network_sessions)
-- -----------------------------------------------------------------------------
-- Detects for TODAY'S bounded batch:
--   (A) NULL primary identifier  -> session_id IS NULL OR customer_id IS NULL
--   (B) Duplicate session_id     -> logging retries double-counting data usage
--
-- WHY IT MATTERS:
--   (A) NULL session_id breaks dedup; NULL customer_id orphans usage from the
--       customer, understating their consumption and skewing usage analytics.
--   (B) Duplicate sessions inflate data_used_mb and session counts, which feeds
--       both the revenue-vs-usage mismatch use case and the churn session count.
-- =============================================================================

DELETE FROM quality.quarantine
WHERE source_system = 'network_sessions'
  AND detected_at::date = DATE '{{ ds }}';

-- NULL identifiers
INSERT INTO quality.quarantine (payload, source_system, detected_at)
SELECT to_jsonb(s), 'network_sessions', now()
FROM {{ params.source_schema }}.src_network_sessions AS s
WHERE CAST(s.session_date AS DATE)
        >= DATE '{{ params.t_start or ds }}'
  AND CAST(s.session_date AS DATE)
        <  (DATE '{{ params.t_end or next_ds }}')
  AND (s.session_id IS NULL OR s.customer_id IS NULL);

-- Duplicate session_ids
INSERT INTO quality.quarantine (payload, source_system, detected_at)
SELECT to_jsonb(s), 'network_sessions', now()
FROM {{ params.source_schema }}.src_network_sessions AS s
WHERE s.session_id IN (
        SELECT session_id
        FROM {{ params.source_schema }}.src_network_sessions
        WHERE CAST(session_date AS DATE)
                >= DATE '{{ params.t_start or ds }}'
          AND CAST(session_date AS DATE)
                <  (DATE '{{ params.t_end or next_ds }}')
          AND session_id IS NOT NULL
        GROUP BY session_id
        HAVING COUNT(*) > 1
      )
  AND CAST(s.session_date AS DATE)
        >= DATE '{{ params.t_start or ds }}'
  AND CAST(s.session_date AS DATE)
        <  (DATE '{{ params.t_end or next_ds }}');

-- HARD GATE
DO $$
DECLARE bad_rows INT;
BEGIN
    SELECT COUNT(*) INTO bad_rows
    FROM quality.quarantine
    WHERE source_system = 'network_sessions'
      AND detected_at::date = DATE '{{ ds }}';

    IF bad_rows > 0 THEN
        RAISE EXCEPTION
          'QUALITY GATE FAILED: % session rows quarantined for %, blocking stg_sessions',
          bad_rows, DATE '{{ ds }}';
    END IF;
END $$;
