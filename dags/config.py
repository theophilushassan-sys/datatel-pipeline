from __future__ import annotations

import os
from datetime import timedelta

import yaml

_CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "pipeline_config.yaml")
with open(os.path.abspath(_CONFIG_PATH)) as _f:
    CFG = yaml.safe_load(_f)

SQL_ROOT = "sql"

PG_CONN = CFG["connections"]["postgres"]
GCP_CONN = CFG["connections"]["gcp"]
GCP = CFG["gcp"]
PG = CFG["postgres"]
CHURN = CFG["churn_rule"]

COMMON_PARAMS = {
    "source_schema": PG["source_schema"],
    "bq_project": GCP["project_id"],
    "bq_location": GCP["location"],
    "bq_dataset": GCP["bq_dataset"],
    "bq_staging_dataset": GCP["bq_staging_dataset"],
    "tenure_grace_days": CHURN["tenure_grace_days"],
    "churn_min_sessions": CHURN["min_sessions"],
    "churn_min_revenue": CHURN["min_revenue_naira"],
}

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False,
}
