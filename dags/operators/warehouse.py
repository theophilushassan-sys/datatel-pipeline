from __future__ import annotations

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.google.cloud.transfers.postgres_to_gcs import (
    PostgresToGCSOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)

from config import PG_CONN, GCP_CONN, GCP, PG, SQL_ROOT, COMMON_PARAMS


def create_warehouse_operators():
    build_dw_source = SQLExecuteQueryOperator(
        task_id="build_dw_source", conn_id=PG_CONN,
        sql=f"{SQL_ROOT}/warehouse/build_dw_source.sql", params=COMMON_PARAMS)

    bq_create = BigQueryInsertJobOperator(
        task_id="bq_create_tables",
        gcp_conn_id=GCP_CONN,
        configuration={"query": {
            "query": f"{SQL_ROOT}/warehouse/bq_create_tables.sql",
            "useLegacySql": False,
        }},
        params=COMMON_PARAMS,
    )

    export_to_gcs = PostgresToGCSOperator(
        task_id="export_dw_source_to_gcs",
        postgres_conn_id=PG_CONN,
        gcp_conn_id=GCP_CONN,
        sql=f"SELECT * FROM {PG['transform_schema']}.dw_source",
        bucket=GCP["gcs_bucket"],
        filename=f"{GCP['gcs_prefix']}/{{{{ ds }}}}/part-{{{{ ts_nodash }}}}-{{}}.json",
        export_format="json",
        gzip=False,
    )

    load_to_bq_staging = GCSToBigQueryOperator(
        task_id="load_to_bq_staging",
        gcp_conn_id=GCP_CONN,
        bucket=GCP["gcs_bucket"],
        source_objects=[f"{GCP['gcs_prefix']}/{{{{ ds }}}}/part-*"],
        destination_project_dataset_table=(
            f"{GCP['project_id']}.{GCP['bq_staging_dataset']}.stg_dw_user_analytics"),
        source_format="NEWLINE_DELIMITED_JSON",
        write_disposition="WRITE_TRUNCATE",
        autodetect=False,
    )

    bq_merge = BigQueryInsertJobOperator(
        task_id="bq_merge_dw",
        gcp_conn_id=GCP_CONN,
        configuration={"query": {
            "query": f"{SQL_ROOT}/warehouse/bq_merge_dw.sql",
            "useLegacySql": False,
        }},
        params=COMMON_PARAMS,
    )

    return build_dw_source, bq_create, export_to_gcs, load_to_bq_staging, bq_merge
