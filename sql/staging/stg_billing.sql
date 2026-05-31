-- =============================================================================
-- staging/stg_billing.sql
-- -----------------------------------------------------------------------------
-- Produces a clean, typed, deduplicated copy of billing for the WINDOW.
--   * Dedup transaction_id, keeping the MOST RECENT record
--   * NULL amount -> 0
--   * transaction_date text -> timestamptz
--
-- INCREMENTAL + IDEMPOTENT:
--   We DELETE the window slice, then re-INSERT it. Re-running the same date
--   reproduces the identical slice (idempotent) and never double-loads, because
--   the delete clears the slice first. Only the bounded window is touched, so
--   history is never reprocessed.
--
-- DEDUP CHOICE (deliverable justification):
--   ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY transaction_date DESC)
--   then keep rn = 1. Chosen over:
--     - DISTINCT ON: Postgres-only and harder to extend to tie-breakers.
--     - GROUP BY + MAX: can't return the full winning row cleanly, only columns.
--     - aggregate "pick any": non-deterministic; violates idempotency.
--   ROW_NUMBER is deterministic, portable, and lets us add stable tie-breakers
--   (here transaction_id) so the SAME row wins on every rerun.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.stg_billing (
    transaction_id    TEXT        PRIMARY KEY,
    customer_id       TEXT        NOT NULL,
    amount            NUMERIC(14,2) NOT NULL DEFAULT 0,
    transaction_ts    TIMESTAMPTZ NOT NULL,
    transaction_date  DATE        NOT NULL,
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Idempotent window clear (delete-then-load on the bounded slice only).
DELETE FROM staging.stg_billing
WHERE transaction_date >= DATE '{{ params.t_start or ds }}'
  AND transaction_date <  DATE '{{ params.t_end or next_ds }}';

INSERT INTO staging.stg_billing
    (transaction_id, customer_id, amount, transaction_ts, transaction_date)
SELECT transaction_id,
       customer_id,
       COALESCE(amount, 0)                       AS amount,
       transaction_date::timestamptz             AS transaction_ts,
       transaction_date::date                    AS transaction_date
FROM (
    SELECT b.*,
           ROW_NUMBER() OVER (
               PARTITION BY b.transaction_id
               ORDER BY b.transaction_date::timestamptz DESC, b.transaction_id
           ) AS rn
    FROM {{ params.source_schema }}.src_billing_transactions AS b
    WHERE CAST(b.transaction_date AS DATE)
            >= DATE '{{ params.t_start or ds }}'
      AND CAST(b.transaction_date AS DATE)
            <  DATE '{{ params.t_end or next_ds }}'
      AND b.transaction_id IS NOT NULL      -- guaranteed by the gate, belt & braces
      AND b.customer_id   IS NOT NULL
) ranked
WHERE rn = 1;
