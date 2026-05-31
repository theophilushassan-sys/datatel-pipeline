from __future__ import annotations

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

from config import PG_CONN, SQL_ROOT, COMMON_PARAMS


def create_transform_operators():
    agg_user_revenue = SQLExecuteQueryOperator(
        task_id="agg_user_revenue", conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/transformations/agg_user_revenue.sql", params=COMMON_PARAMS)
    agg_user_usage = SQLExecuteQueryOperator(
        task_id="agg_user_usage", conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/transformations/agg_user_usage.sql", params=COMMON_PARAMS)
    agg_monthly_revenue = SQLExecuteQueryOperator(
        task_id="agg_monthly_revenue", conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/transformations/agg_monthly_revenue.sql", params=COMMON_PARAMS)
    agg_arpu = SQLExecuteQueryOperator(
        task_id="agg_arpu", conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/transformations/agg_arpu.sql", params=COMMON_PARAMS)
    session_buckets = SQLExecuteQueryOperator(
        task_id="session_buckets", conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/transformations/session_buckets.sql", params=COMMON_PARAMS)
    agg_session_distribution = SQLExecuteQueryOperator(
        task_id="agg_session_distribution", conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/transformations/agg_session_distribution.sql", params=COMMON_PARAMS)

    return (agg_user_revenue, agg_user_usage, agg_monthly_revenue,
            agg_arpu, session_buckets, agg_session_distribution)
