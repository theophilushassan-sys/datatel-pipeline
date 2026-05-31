from __future__ import annotations

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from config import PG_CONN, SQL_ROOT, COMMON_PARAMS


def create_staging_operators():
    stg_billing = SQLExecuteQueryOperator(
        task_id="stg_billing",
        conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/staging/stg_billing.sql",
        params=COMMON_PARAMS,
    )
    stg_sessions = SQLExecuteQueryOperator(
        task_id="stg_sessions",
        conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/staging/stg_sessions.sql",
        params=COMMON_PARAMS,
    )
    stg_customers = SQLExecuteQueryOperator(
        task_id="stg_customers",
        conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/staging/stg_customers.sql",
        params=COMMON_PARAMS,
    )

    return stg_billing, stg_sessions, stg_customers
