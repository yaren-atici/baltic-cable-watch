import json
from datetime import datetime, timezone

from cablewatch import config


def subscription_message(api_key):
    boxes = [[[lat_min, lon_min], [lat_max, lon_max]] for lat_min, lon_min, lat_max, lon_max in config.BALTIC_BOXES]
    return {
        "APIKey": api_key,
        "BoundingBoxes": boxes,
        "FilterMessageTypes": config.POSITION_TYPES + config.STATIC_TYPES,
    }


def parse_time(value):
    # aisstream sends e.g. "2026-11-27 10:15:03.123456789 +0000 UTC"
    if not value:
        return None
    try:
        return datetime.strptime(value[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def to_bronze_row(raw, received_at):
    """Keeps the raw json and pulls out a few fields we need for routing."""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    try:
        msg = json.loads(raw)
    except json.JSONDecodeError:
        return None

    if "error" in msg:
        raise ValueError(f"aisstream error: {msg['error']}")

    message_type = msg.get("MessageType")
    meta = msg.get("MetaData") or {}
    if message_type not in config.POSITION_TYPES + config.STATIC_TYPES:
        return None

    mmsi = meta.get("MMSI")
    if mmsi is None:
        mmsi = (msg.get("Message", {}).get(message_type) or {}).get("UserID")

    return {
        "received_at": received_at,
        "message_type": message_type,
        "mmsi": int(mmsi) if mmsi is not None else None,
        "ts_utc": parse_time(meta.get("time_utc")) or received_at,
        "raw": raw,
    }
