"""DAGs for the existing video extractor and analytics snapshot loading."""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.decorators import task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from api.video_stats import (
    get_playlist_id,
    get_video_ids,
    extract_video_data,
    save_data_to_json,
)
from datawarehouse.analytics_dwh import staging_table as analytics_staging_table
from datawarehouse.analytics_dwh import core_table as analytics_core_table
from datawarehouse.analytics_data_utils import close_conn_cursor, get_conn_cursor
from datawarehouse.legacy_dwh import staging_table as legacy_staging_table
from datawarehouse.legacy_dwh import core_table as legacy_core_table


local_tz = ZoneInfo("America/New_York")
default_args = {
    "owner": "dataengineers",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": "dataengineers@example.com",
    "retries": 0,
}


with DAG(
    dag_id="produce_json",
    default_args=default_args,
    schedule_interval="0 14 * * *",
    start_date=datetime(2024, 6, 1, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["youtube", "video_stats"],
) as dag_produce:
    playlist_id = get_playlist_id()
    video_ids = get_video_ids(playlist_id)
    extracted_data = extract_video_data(video_ids)
    save_to_json_task = save_data_to_json(extracted_data)
    playlist_id >> video_ids >> extracted_data >> save_to_json_task
    trigger_update_db = TriggerDagRunOperator(
        task_id="trigger_update_db", trigger_dag_id="update_db"
    )
    save_to_json_task >> trigger_update_db


with DAG(
    dag_id="update_db",
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2024, 6, 1, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["youtube", "video_stats"],
) as dag_update:
    legacy_staging = legacy_staging_table()
    legacy_core = legacy_core_table(legacy_staging)
    trigger_data_quality = TriggerDagRunOperator(
        task_id="trigger_data_quality", trigger_dag_id="data_quality"
    )
    legacy_core >> trigger_data_quality


@task
def validate_legacy_data():
    connection, cursor = get_conn_cursor()
    try:
        cursor.execute("""
            SELECT
              (SELECT COUNT(*) FROM staging.yt_api_history),
              (SELECT COUNT(*) FROM core.yt_api_history),
              (SELECT COUNT(*) FROM core.yt_api),
              (SELECT COUNT(*) FROM staging.yt_api_history AS staging
               WHERE NOT EXISTS (
                 SELECT 1 FROM core.yt_api_history AS core
                 WHERE core."Video_ID" = staging."Video_ID"
                   AND core."Snapshot_Date" = staging."Snapshot_Date"))
        """)
        staging_count, core_count, latest_count, missing_count = cursor.fetchone()
        if not staging_count or not latest_count or core_count != staging_count or missing_count:
            raise ValueError("Legacy staging/core counts or snapshot keys do not match")
    finally:
        close_conn_cursor(connection, cursor)


with DAG(
    dag_id="data_quality",
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2024, 6, 1, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["youtube", "data_quality"],
) as dag_quality:
    validate_legacy_data()


@task
def validate_analytics_snapshots():
    """Check that every staging snapshot also exists in core."""
    connection, cursor = get_conn_cursor()
    try:
        cursor.execute("""
            SELECT COUNT(*) FROM staging.yt_analytics AS staging
            WHERE NOT EXISTS (
                SELECT 1 FROM core.yt_analytics AS core
                WHERE core.video_id = staging.video_id
                  AND core.collected_at = staging.collected_at
            )
        """)
        missing_count = cursor.fetchone()[0]
        if missing_count:
            raise ValueError(f"{missing_count} analytics snapshots missing from core")
    finally:
        close_conn_cursor(connection, cursor)


with DAG(
    dag_id="update_analytics_db",
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2024, 6, 1, tzinfo=local_tz),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    tags=["youtube", "analytics"],
) as dag_analytics:
    analytics_staging = analytics_staging_table(
        data_dir="/opt/airflow/data", pattern="YT_analytics_*.json"
    )
    analytics_core = analytics_core_table(analytics_staging)
    analytics_core >> validate_analytics_snapshots()
