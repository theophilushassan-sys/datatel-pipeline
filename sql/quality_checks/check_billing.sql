-- =============================================================================
-- quality_checks/check_billing.sql   (SOURCE = billing_transactions)
-- -----------------------------------------------------------------------------
-- Detects, for TODAY'S bounded batch only:
--   (A) NULL primary identifier  -> transaction_id IS NULL  OR customer_id IS NULL
--   (B) Duplicate transaction_id -> same id appears > 1 time in the window
--
-- Behaviour:
--   1. Remove any prior quarantine rows for this source+window (idempotent rerun)
--   2. Insert offending rows as JSON into quality.quarantine
--   3. HARD GATE: if any offending rows exist, raise an exception so the Airflow
--      task FAILS and staging for billing never runs on dirty data.
--
-- WHY IT MATTERS:
--   (A) A NULL transaction_id makes dedup impossible and a NULL customer_id
--       silently drops revenue from the customer it belongs to -> understated
--       ARPU and corrupted churn signals.
--   (B) Duplicate transaction_ids (retry storms) double-count revenue, inflating
--       every downstream aggregate and the warehouse table.
--
-- Window is injected by the DAG via params; defaults to the run's logical date.
-- =============================================================================

-- Step 1: idempotent cleanup of this source's quarantine rows for the window.
DELETE FROM quality.quarantine
WHERE source_system = 'billing_transactions'
  AND detected_at::date = DATE '{{ ds }}';

-- Step 2: quarantine NULL-identifier rows.
INSERT INTO quality.quarantine (payload, source_system, detected_at)
SELECT to_jsonb(b) AS payload,
       'billing_transactions',
       now()
FROM {{ params.source_schema }}.src_billing_transactions AS b
WHERE CAST(b.transaction_date AS DATE)
        >= DATE '{{ params.t_start or ds }}'
  AND CAST(b.transaction_date AS DATE)
        <  (DATE '{{ params.t_end or next_ds }}')
  AND (b.transaction_id IS NULL OR b.customer_id IS NULL);

-- Step 3: quarantine duplicate transaction_ids within the window.
INSERT INTO quality.quarantine (payload, source_system, detected_at)
SELECT to_jsonb(b) AS payload,
       'billing_transactions',
       now()
FROM {{ params.source_schema }}.src_billing_transactions AS b
WHERE b.transaction_id IN (
        SELECT transaction_id
        FROM {{ params.source_schema }}.src_billing_transactions
        WHERE CAST(transaction_date AS DATE)
                >= DATE '{{ params.t_start or ds }}'
          AND CAST(transaction_date AS DATE)
                <  (DATE '{{ params.t_end or next_ds }}')
          AND transaction_id IS NOT NULL
        GROUP BY transaction_id
        HAVING COUNT(*) > 1
      )
  AND CAST(b.transaction_date AS DATE)
        >= DATE '{{ params.t_start or ds }}'
  AND CAST(b.transaction_date AS DATE)
        <  (DATE '{{ params.t_end or next_ds }}');

-- Step 4: HARD GATE. Raise if anything was quarantined this run for this source.
DO $$
DECLARE bad_rows INT;
BEGIN
    SELECT COUNT(*) INTO bad_rows
    FROM quality.quarantine
    WHERE source_system = 'billing_transactions'
      AND detected_at::date = DATE '{{ ds }}';

    IF bad_rows > 0 THEN
        RAISE EXCEPTION
          'QUALITY GATE FAILED: % billing rows quarantined for %, blocking stg_billing',
          bad_rows, DATE '{{ ds }}';
    END IF;
END $$;
