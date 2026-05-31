-- =============================================================================
-- quality_checks/00_create_quarantine.sql
-- -----------------------------------------------------------------------------
-- The quarantine table holds every record that fails a Stage 1 gate.
-- Mandated 3-column shape:
--   payload      : the ENTIRE offending source row, as JSON (lossless capture)
--   source_system: 'customers' | 'billing_transactions' | 'network_sessions'
--   detected_at  : when the gate caught it
--
-- Run once (idempotent). The DAG truncates the current window per source
-- before re-inserting, so reruns never pile up duplicate quarantine rows.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS quality;

CREATE TABLE IF NOT EXISTS quality.quarantine (
    payload       JSONB        NOT NULL,
    source_system TEXT         NOT NULL,
    detected_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- Helps the per-run cleanup delete only the rows it owns.
CREATE INDEX IF NOT EXISTS ix_quarantine_source_detected
    ON quality.quarantine (source_system, detected_at);
