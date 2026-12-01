"""Load the older six-field YouTube exports into latest and history tables."""

import json
import logging
import re
from datetime import date, datetime, timezone
from pathlib import Path

from airflow.decorators import task
from psycopg2 import sql

from .analytics_data_utils import close_conn_cursor, get_conn_cursor

logger = logging.getLogger(__name__)
FILENAME = re.compile(r"YT_data_(\d{4}-\d{2}-\d{2})\.json\Z")
COLUMNS = (
    "Video_ID", "Video_Title", "Upload_Date", "Video_Views",
    "Likes_Count", "Comments_Count", "Snapshot_Date",
)


def _count(value, name):
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a nonnegative integer")
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a nonnegative integer") from exc
    if number < 0 or str(value).strip() != str(number):
        raise ValueError(f"{name} must be a nonnegative integer")
    return number


def _row(record, snapshot_date):
    required = ("video_id", "title", "published_at", "view_count", "like_count", "comment_count")
    if not isinstance(record, dict) or any(name not in record for name in required):
        raise ValueError("Older JSON row is missing required fields")
    video_id = record["video_id"]
    title = record["title"]
    if not isinstance(video_id, str) or not video_id or len(video_id) > 11:
        raise ValueError("Invalid video_id")
    if not isinstance(title, str) or not title:
        raise ValueError("Invalid title")
    published = datetime.fromisoformat(record["published_at"].replace("Z", "+00:00"))
    if published.tzinfo is None:
        raise ValueError("published_at must contain a timezone")
    return {
        "Video_ID": video_id,
        "Video_Title": title,
        "Upload_Date": published.astimezone(timezone.utc),
        "Video_Views": _count(record["view_count"], "view_count"),
        "Likes_Count": _count(record["like_count"], "like_count"),
        "Comments_Count": _count(record["comment_count"], "comment_count"),
        "Snapshot_Date": snapshot_date,
    }


def _files(data_dir):
    matched = []
    for path in Path(data_dir).glob("YT_data_*.json"):
        match = FILENAME.fullmatch(path.name)
        if match:
            matched.append((date.fromisoformat(match.group(1)), path))
    if not matched:
        raise FileNotFoundError(f"No date-only YT_data exports found in {data_dir}")
    return sorted(matched)


def _create_tables(cursor, schema):
    if schema not in ("staging", "core"):
        raise ValueError("Invalid schema")
    identifier = sql.Identifier(schema)
    cursor.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(identifier))
    for table, key in (("yt_api_history", 'PRIMARY KEY ("Video_ID", "Snapshot_Date")'),
                       ("yt_api", 'PRIMARY KEY ("Video_ID")')):
        cursor.execute(sql.SQL("""
            CREATE TABLE IF NOT EXISTS {}.{} (
                "Video_ID" VARCHAR(11) NOT NULL,
                "Video_Title" TEXT NOT NULL,
                "Upload_Date" TIMESTAMPTZ NOT NULL,
                "Video_Views" BIGINT NOT NULL,
                "Likes_Count" BIGINT NOT NULL,
                "Comments_Count" BIGINT NOT NULL,
                "Snapshot_Date" DATE NOT NULL,
                {}
            )
        """).format(identifier, sql.Identifier(table), sql.SQL(key)))


def _write(cursor, schema, row):
    identifiers = sql.SQL(", ").join(map(sql.Identifier, COLUMNS))
    placeholders = sql.SQL(", ").join(sql.Placeholder(name) for name in COLUMNS)
    for table in ("yt_api_history", "yt_api"):
        updates = sql.SQL(", ").join(
            sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(name), sql.Identifier(name))
            for name in COLUMNS if name != "Video_ID" and (table != "yt_api_history" or name != "Snapshot_Date")
        )
        conflict = sql.SQL('("Video_ID", "Snapshot_Date")' if table == "yt_api_history" else '("Video_ID")')
        condition = sql.SQL("") if table == "yt_api_history" else sql.SQL(
            ' WHERE {}."Snapshot_Date" <= EXCLUDED."Snapshot_Date"'
        ).format(sql.Identifier(table))
        cursor.execute(sql.SQL("""
            INSERT INTO {}.{} ({}) VALUES ({})
            ON CONFLICT {} DO UPDATE SET {}{}
        """).format(sql.Identifier(schema), sql.Identifier(table), identifiers,
                    placeholders, conflict, updates, condition), row)


@task
def staging_table(data_dir="/opt/airflow/data"):
    rows = []
    for snapshot_date, path in _files(data_dir):
        with path.open(encoding="utf-8") as handle:
            records = json.load(handle)
        if not isinstance(records, list):
            raise ValueError(f"{path}: expected a JSON list")
        rows.extend(_row(record, snapshot_date) for record in records)
        logger.info("Read %s rows from %s", len(records), path)
    connection, cursor = get_conn_cursor()
    try:
        _create_tables(cursor, "staging")
        for row in rows:
            _write(cursor, "staging", row)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        close_conn_cursor(connection, cursor)
    return len(rows)


@task
def core_table(_staging_count=None):
    connection, cursor = get_conn_cursor()
    try:
        _create_tables(cursor, "core")
        identifiers = sql.SQL(", ").join(map(sql.Identifier, COLUMNS))
        for table in ("yt_api_history", "yt_api"):
            updates = sql.SQL(", ").join(
                sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(name), sql.Identifier(name))
                for name in COLUMNS if name != "Video_ID" and (table != "yt_api_history" or name != "Snapshot_Date")
            )
            conflict = sql.SQL('("Video_ID", "Snapshot_Date")' if table == "yt_api_history" else '("Video_ID")')
            condition = sql.SQL("") if table == "yt_api_history" else sql.SQL(
                ' WHERE {}."Snapshot_Date" <= EXCLUDED."Snapshot_Date"'
            ).format(sql.Identifier(table))
            cursor.execute(sql.SQL("""
                INSERT INTO {}.{} ({}) SELECT {} FROM {}.{} WHERE TRUE
                ON CONFLICT {} DO UPDATE SET {}{}
            """).format(sql.Identifier("core"), sql.Identifier(table), identifiers,
                        identifiers, sql.Identifier("staging"), sql.Identifier(table),
                        conflict, updates, condition))
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        close_conn_cursor(connection, cursor)
