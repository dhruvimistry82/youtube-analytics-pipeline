"""Validate and normalize the twelve-field analytics export."""

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation


FIELDS = (
    "video_id", "channel", "title", "published_at", "collected_at",
    "duration_seconds", "view_count", "like_count", "comment_count",
    "engagement_rate", "video_age_days", "avg_views_per_day",
)


def _timestamp(value, name):
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"{name} must be an ISO 8601 string")
    if parsed.tzinfo is None:
        raise ValueError(f"{name} must include a timezone")
    return parsed.astimezone(timezone.utc)


def _integer(value, name):
    if isinstance(value, bool) or value is None:
        raise ValueError(f"{name} must be a nonnegative integer")
    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a nonnegative integer") from exc
    if result < 0 or str(value).strip() not in (str(result), f"{result}.0"):
        raise ValueError(f"{name} must be a nonnegative integer")
    return result


def _decimal(value, name):
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError) as exc:
        raise ValueError(f"{name} must be numeric") from exc
    if not result.is_finite() or result < 0:
        raise ValueError(f"{name} must be finite and nonnegative")
    return result


def transform_data(row):
    missing = set(FIELDS) - row.keys()
    if missing:
        raise ValueError(f"missing analytics fields: {', '.join(sorted(missing))}")
    result = {name: row[name] for name in FIELDS}
    for name in ("video_id", "channel", "title"):
        if not isinstance(result[name], str) or not result[name].strip():
            raise ValueError(f"{name} must be a nonempty string")
    if len(result["video_id"]) > 11:
        raise ValueError("video_id exceeds 11 characters")
    for name in ("published_at", "collected_at"):
        result[name] = _timestamp(result[name], name)
    for name in ("duration_seconds", "view_count"):
        result[name] = _integer(result[name], name)
    for name in ("like_count", "comment_count"):
        result[name] = None if result[name] is None else _integer(result[name], name)
    for name in ("video_age_days", "avg_views_per_day"):
        result[name] = _decimal(result[name], name)
    result["engagement_rate"] = (
        None if result["engagement_rate"] is None
        else _decimal(result["engagement_rate"], "engagement_rate")
    )
    return result
