-- =============================================================================
-- quality_checks/check_customers.sql   (SOURCE = customers)
-- -----------------------------------------------------------------------------
-- stg_customers has NO reliable activity timestamp (see Q3), so this check is
-- NOT windowed by event time. It validates the full master register each run.
--
-- Detects:
--   (A) NULL primary identifier  -> customer_id IS NULL
--   (B) Duplicate customer_id    -> the PK must be unique; dupes would fan out
--                                   every join in the warehouse table.
--
-- WHY IT MATTERS:
--   A NULL or duplicate customer_id in the master register corrupts the LEFT
--   JOIN spine of dw_user_analytics: a customer could appear multiple times or
--   not at all, silently breaking "every customer must appear exactly once".
-- =============================================================================

DELETE FROM quality.quarantine
WHERE source_system = 'customers'
  AND detected_at::date = DATE '{{ ds }}';

-- NULL PK
INSERT INTO quality.quarantine (payload, source_system, detected_at)
SELECT to_jsonb(c), 'customers', now()
FROM {{ params.source_schema }}.src_customers AS c
WHERE c.customer_id IS NULL;

-- Duplicate PK
INSERT INTO quality.quarantine (payload, source_system, detected_at)
SELECT to_jsonb(c), 'customers', now()
FROM {{ params.source_schema }}.src_customers AS c
WHERE c.customer_id IN (
        SELECT customer_id
        FROM {{ params.source_schema }}.src_customers
        WHERE customer_id IS NOT NULL
        GROUP BY customer_id
        HAVING COUNT(*) > 1
      );

-- HARD GATE
DO $$
DECLARE bad_rows INT;
BEGIN
    SELECT COUNT(*) INTO bad_rows
    FROM quality.quarantine
    WHERE source_system = 'customers'
      AND detected_at::date = DATE '{{ ds }}';

    IF bad_rows > 0 THEN
        RAISE EXCEPTION
          'QUALITY GATE FAILED: % customer rows quarantined for %, blocking stg_customers',
          bad_rows, DATE '{{ ds }}';
    END IF;
END $$;
