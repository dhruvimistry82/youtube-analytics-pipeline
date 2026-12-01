"""Airflow TaskFlow tasks for the YouTube analytics snapshot tables."""

import logging

from airflow.decorators import task
from psycopg2 import sql

from .analytics_data_loading import load_files, load_path
from .analytics_data_modification import load_snapshots
from .analytics_data_transformations import FIELDS
from .analytics_data_utils import TABLE, close_conn_cursor, get_conn_cursor

logger = logging.getLogger(__name__)


@task
def staging_table(json_path=None, data_dir="/opt/airflow/data", pattern="*.json"):
    """Load one extractor output or backfill all matching JSON exports."""
    files = [(json_path, load_path(json_path))] if json_path else list(load_files(data_dir, pattern))
    if not files:
        raise FileNotFoundError(f"No analytics JSON files matched {data_dir}/{pattern}")
    connection, cursor = get_conn_cursor()
    try:
        total = 0
        for path, records in files:
            total += load_snapshots(records, connection, schemas=("staging",))
            logger.info("Loaded %s analytics rows from %s", len(records), path)
        return total
    finally:
        close_conn_cursor(connection, cursor)


@task
def core_table(_staging_count=None):
    """Copy every staged snapshot into core with an idempotent upsert."""
    connection, cursor = get_conn_cursor()
    try:
        cursor.execute(sql.SQL("SELECT {} FROM {}.{}").format(
            sql.SQL(", ").join(map(sql.Identifier, FIELDS)),
            sql.Identifier("staging"),
            sql.Identifier(TABLE),
        ))
        records = [dict(zip(FIELDS, row)) for row in cursor.fetchall()]
        total = load_snapshots(records, connection, schemas=("core",))
        logger.info("Loaded %s analytics snapshots into core", total)
        return total
    except Exception:
        connection.rollback()
        raise
    finally:
        close_conn_cursor(connection, cursor)
