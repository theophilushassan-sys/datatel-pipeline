"""
datatel_pipeline.py  —  ORCHESTRATION ONLY.

This DAG contains NO business or transformation logic. It only:
  * reads environment config (connections, GCS, BigQuery) from config/pipeline_config.yaml
  * declares the date-window params operators can override from the UI
  * wires SQL files to operators in the correct dependency order with deliberate
    parallelism
  * passes Jinja tokens / params into each SQL file

All logic lives in the .sql files under sql/. See discussion answers in
DISCUSSION_ANSWERS.md.
"""

from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param

from config import DEFAULT_ARGS
from operators.quality import create_quality_operators
from operators.staging import create_staging_operators
from operators.transforms import create_transform_operators
from operators.warehouse import create_warehouse_operators

with DAG(
    dag_id="datatel_pipeline",
    description="DataTel ELT: PG quality->staging->transform-> BigQuery dw_user_analytics",
    schedule="0 2 * * *",
    start_date=datetime(2026, 5, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    template_searchpath=[os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))],
    params={
        "t_start": Param(default=None, type=["null", "string"],
                         description="Window start date YYYY-MM-DD (defaults to {{ ds }})"),
        "t_end": Param(default=None, type=["null", "string"],
                       description="Window end date EXCLUSIVE YYYY-MM-DD (defaults to {{ next_ds }})"),
    },
    tags=["datatel", "elt", "bigquery"],
) as dag:

    create_quarantine, gate_billing, gate_sessions, gate_customers = (
        create_quality_operators())
    stg_billing, stg_sessions, stg_customers = create_staging_operators()
    (agg_user_revenue, agg_user_usage, agg_monthly_revenue,
     agg_arpu, session_buckets, agg_session_distribution) = create_transform_operators()
    (build_dw_source, bq_create, export_to_gcs,
     load_to_bq_staging, bq_merge) = create_warehouse_operators()

    # --- Dependency graph (deliberate parallelism) ---
    create_quarantine >> [gate_billing, gate_sessions, gate_customers]

    gate_billing  >> stg_billing
    gate_sessions >> stg_sessions
    gate_customers >> stg_customers

    stg_billing >> [agg_user_revenue, agg_monthly_revenue]
    agg_monthly_revenue >> agg_arpu
    stg_customers >> agg_arpu

    stg_sessions >> [agg_user_usage, session_buckets]
    session_buckets >> agg_session_distribution

    [stg_customers, agg_user_revenue, agg_user_usage, agg_arpu,
     agg_session_distribution] >> build_dw_source

    build_dw_source >> export_to_gcs
    bq_create >> load_to_bq_staging
    export_to_gcs >> load_to_bq_staging >> bq_merge
