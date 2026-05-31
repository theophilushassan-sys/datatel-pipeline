# DataTel Pipeline — Discussion Answers & Design Justifications

Each answer points to the file that implements it.

---

## Q1 — Incremental staging boundary; record that arrives two days late
**Boundary:** event time. `stg_billing` / `stg_sessions` load only rows whose
`transaction_date` / `session_date` fall in the half-open window
`[t_start, t_end)`, where `t_start` defaults to `{{ ds }}` and `t_end` to
`{{ next_ds }}`. "Already loaded" = any date `< t_start`; "new" = inside the
window. The window is **delete-then-insert** (`stg_billing.sql`,
`stg_sessions.sql`), so rerunning a date reproduces an identical slice.

**Two-days-late record:** its `transaction_date` is two days in the past, so
today's window will not pick it up. It is recovered by re-running the DAG for
*that* historical date via the `t_start`/`t_end` UI params — the delete-then-load
on that day's slice pulls the late row in without disturbing other days. This is
why event time, not arrival time, defines the boundary.

## Q2 — Keeping lifetime aggregates correct without daily full rebuild from source
The expensive work (raw dedup, casting, NULL handling) happens **incrementally**
in staging; staging is the accumulating clean store. The Stage-3 aggregates
(`agg_user_revenue.sql` etc.) are then **full rebuilds off staging**, not off the
raw source. Reading already-clean staging is cheap, and a full recompute is
*always* correct — it can never go stale or double-count the way an additive
delta-merge of lifetime sums could if a window were reprocessed. So we get
incremental cost on the heavy layer and correctness on the summary layer.

## Q3 — `stg_customers` has no reliable activity timestamp
`created_at` is *registration* time, not activity, and a profile edit (name,
email, country) does not move it. An event-time incremental filter would
therefore silently miss updates to existing customers. So `stg_customers.sql`
loads as a **full idempotent UPSERT** (`INSERT … ON CONFLICT DO UPDATE`) every
run: cheap (the master register is small), and the dimension always reflects the
newest profile state. (`check_customers.sql` likewise validates the full table,
not a window.)

## Q4 — BigQuery write pattern for new + returning customers; why not overwrite
`bq_merge_dw.sql` uses **MERGE on `customer_id`**: matched → UPDATE (returning
customer, refreshed metrics), not-matched → INSERT (new customer). Idempotent:
reruns update in place, never duplicate. A simple TRUNCATE+INSERT overwrite would
break under windowed reprocessing — if an operator reprocesses a partial slice,
the overwrite would **delete every customer not in that slice**, destroying
history. MERGE only touches keys present and leaves the rest intact.

## Q5 — Billing arrives six hours late one night
With event-time windows, the run still loads whatever has *arrived* for the
window; rows that land after the DAG runs are simply absent until that date is
reprocessed (see Q1). **Detection/alerting (in `config/pipeline_config.yaml`
`monitoring`):** add a freshness/volume check task that compares
`MAX(arrival/loaded_at)` lag against `source_arrival_sla_hours` and row counts
against `expected_min_rows`; breach → fail/alert (e.g. Airflow SLA miss or an
alert task). That surfaces "billing is thin/late tonight" instead of silently
publishing an under-counted day.

## Q6 — Customer in billing but not in `src_customers` (orphan). Trace:
- **Stage 1:** billing gate checks NULL ids + dup `transaction_id`. A *present
  but unknown* `customer_id` is not NULL, so it is **not** quarantined.
- **Stage 2:** the row lands in `stg_billing`; no row exists in `stg_customers`.
- **Stage 3:** `agg_user_revenue` will have a row for that orphan customer_id.
- **Stage 4:** `build_dw_source.sql` spine is `stg_customers` via LEFT JOIN, so
  the orphan's revenue is **dropped** from `dw_user_analytics` (no matching
  spine row). The customer never appears.
**Is this acceptable?** It is safe (no crash, no double count) and matches "every
*customer* appears once," but the orphan's revenue silently vanishes from
revenue-ops totals. Recommended improvement: capture orphans (billing keys with
no customer match) into the quarantine/orphan table for follow-up rather than
losing them silently.

## Q7 — Churn rule always flags brand-new users; fix with existing data
The rule (<5 sessions AND <₦1,000) would flag anyone who just registered. The
data to fix it already exists: `customer_since` (from `stg_customers`). In
`build_dw_source.sql` the `churn_risk` flag first checks tenure: if
`now() - customer_since < tenure_grace_days` (configurable, default 30), the
customer is **never flagged** regardless of activity. Only customers past the
grace period are evaluated against the sessions/revenue thresholds. No new data
source is required — only the tenure guard.

---

## Deliverable write-ups
- **Stage 1 four checks:** billing NULL-id + billing dup-id, sessions dup/NULL,
  customers NULL/dup PK — each notes the problem detected and the downstream risk
  inline in its `.sql` file.
- **Stage 2 dedup choice (`stg_billing.sql`):** `ROW_NUMBER()` keep-latest over
  `DISTINCT ON` / `GROUP BY+MAX` for determinism, portability, and stable
  tie-breaking (idempotent winner on every rerun).
- **Stage 3 ARPU division risk (`agg_arpu.sql`):** `NULLIF(active_months,0)` →
  NULL denominator → `COALESCE(...,0)`; no-transaction customers get 0, never a
  divide-by-zero crash.
- **Stage 4 join strategy (`build_dw_source.sql`):** customer dimension as LEFT
  JOIN spine to pre-grouped 1-row-per-customer aggregates → no fan-out, exact
  one row per customer, all metrics zero-defaulted.
