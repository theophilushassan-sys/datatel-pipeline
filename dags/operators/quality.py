from __future__ import annotations

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from config import PG_CONN, SQL_ROOT, COMMON_PARAMS


def create_quality_operators():
    create_quarantine = SQLExecuteQueryOperator(
        task_id="create_quarantine",
        conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/quality_checks/00_create_quarantine.sql",
        params=COMMON_PARAMS,
    )

    gate_billing = SQLExecuteQueryOperator(
        task_id="gate_billing",
        conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/quality_checks/check_billing.sql",
        params=COMMON_PARAMS,
    )
    gate_sessions = SQLExecuteQueryOperator(
        task_id="gate_sessions",
        conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/quality_checks/check_sessions.sql",
        params=COMMON_PARAMS,
    )
    gate_customers = SQLExecuteQueryOperator(
        task_id="gate_customers",
        conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/quality_checks/check_customers.sql",
        params=COMMON_PARAMS,
    )

    return create_quarantine, gate_billing, gate_sessions, gate_customers
