"""Airflow/PostgreSQL connection and snapshot table setup."""

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import sql

TABLE = "yt_analytics"
SCHEMAS = ("staging", "core")


def get_conn_cursor():
    connection = PostgresHook(postgres_conn_id="postgres_db_yt_elt", database="elt_db").get_conn()
    return connection, connection.cursor()


def close_conn_cursor(connection, cursor):
    cursor.close()
    connection.close()


def _schema(schema):
    if schema not in SCHEMAS:
        raise ValueError(f"schema must be one of {SCHEMAS}")
    return sql.Identifier(schema)


def create_schema(schema, cursor):
    cursor.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(_schema(schema)))


def create_table(schema, cursor):
    cursor.execute(sql.SQL("""
        CREATE TABLE IF NOT EXISTS {}.{} (
            video_id VARCHAR(11) NOT NULL,
            channel TEXT NOT NULL,
            title TEXT NOT NULL,
            published_at TIMESTAMPTZ NOT NULL,
            collected_at TIMESTAMPTZ NOT NULL,
            duration_seconds INTEGER NOT NULL,
            view_count BIGINT NOT NULL,
            like_count BIGINT,
            comment_count BIGINT,
            engagement_rate NUMERIC,
            video_age_days NUMERIC NOT NULL,
            avg_views_per_day NUMERIC NOT NULL,
            PRIMARY KEY (video_id, collected_at)
        )
    """).format(_schema(schema), sql.Identifier(TABLE)))


def get_video_ids(cursor, schema):
    cursor.execute(sql.SQL("SELECT DISTINCT video_id FROM {}.{}").format(
        _schema(schema), sql.Identifier(TABLE)))
    return [row[0] for row in cursor.fetchall()]
