-- =============================================================================
-- staging/stg_customers.sql
-- -----------------------------------------------------------------------------
--   * name -> INITCAP (every word capitalised)
--   * email -> lowercase
--   * NULL country -> 'Nigeria'
--   * created_at text -> timestamptz  (exposed downstream as customer_since)
--
-- LOADING STRATEGY (Q3 answer, in code):
--   The customer master has NO reliable activity timestamp. created_at marks
--   REGISTRATION, not edits — a name/email/country correction does not move it.
--   An event-time incremental filter on created_at would therefore MISS profile
--   updates to existing customers entirely. So this table is loaded as a FULL
--   idempotent UPSERT every run: every master row is re-projected and MERGEd on
--   the PK. It is cheap (the master register is small relative to event tables)
--   and guarantees the dimension always reflects the latest profile state.
--
-- Idempotent via INSERT ... ON CONFLICT DO UPDATE (Postgres upsert). Re-running
-- yields identical rows; no duplicates because customer_id is the PK.
-- =============================================================================

CREATE TABLE IF NOT EXISTS staging.stg_customers (
    customer_id     TEXT        PRIMARY KEY,
    customer_name   TEXT,
    email           TEXT,
    country         TEXT        NOT NULL DEFAULT 'Nigeria',
    customer_since  TIMESTAMPTZ,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO staging.stg_customers
    (customer_id, customer_name, email, country, customer_since, loaded_at)
SELECT c.customer_id,
       INITCAP(c.name)                       AS customer_name,
       LOWER(c.email)                        AS email,
       COALESCE(c.country, 'Nigeria')        AS country,
       c.created_at::timestamptz             AS customer_since,
       now()                                 AS loaded_at
FROM {{ params.source_schema }}.src_customers AS c
WHERE c.customer_id IS NOT NULL
ON CONFLICT (customer_id) DO UPDATE
SET customer_name  = EXCLUDED.customer_name,
    email          = EXCLUDED.email,
    country        = EXCLUDED.country,
    customer_since = EXCLUDED.customer_since,
    loaded_at      = EXCLUDED.loaded_at;
