"""Idempotent snapshot writes; no deletion based on a partial export."""

from psycopg2 import sql

from .analytics_data_transformations import FIELDS, transform_data
from .analytics_data_utils import TABLE, _schema


def insert_rows(cursor, schema, row):
    normalized = transform_data(row)
    _upsert_normalized(cursor, schema, normalized)


def _upsert_normalized(cursor, schema, normalized):
    columns = sql.SQL(", ").join(map(sql.Identifier, FIELDS))
    placeholders = sql.SQL(", ").join(sql.Placeholder(name) for name in FIELDS)
    updates = sql.SQL(", ").join(
        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(name), sql.Identifier(name))
        for name in FIELDS if name not in ("video_id", "collected_at")
    )
    cursor.execute(sql.SQL("""
        INSERT INTO {}.{} ({}) VALUES ({})
        ON CONFLICT (video_id, collected_at) DO UPDATE SET {}
    """).format(_schema(schema), sql.Identifier(TABLE), columns, placeholders, updates), normalized)


def update_rows(cursor, schema, row):
    insert_rows(cursor, schema, row)


def load_snapshots(records, connection, schemas=("staging", "core")):
    from .analytics_data_utils import create_schema, create_table

    normalized = [transform_data(row) for row in records]
    try:
        with connection.cursor() as cursor:
            for schema in schemas:
                create_schema(schema, cursor)
                create_table(schema, cursor)
                for row in normalized:
                    _upsert_normalized(cursor, schema, row)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    return len(normalized)
