import json
from datetime import datetime, timezone

import pytest

from cablewatch.ais import parse_time, subscription_message, to_bronze_row
from cablewatch.sample_data import position_message, static_message

NOW = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)


def test_subscription_has_lat_first_boxes():
    msg = subscription_message("key")
    assert len(msg["BoundingBoxes"]) == 3
    for (lat1, lon1), (lat2, lon2) in msg["BoundingBoxes"]:
        assert lat1 < lat2 and lon1 < lon2
        assert 50 < lat1 < 70
    assert "PositionReport" in msg["FilterMessageTypes"]


def test_parse_time():
    expected = datetime(2026, 11, 27, 10, 15, 3, tzinfo=timezone.utc)
    assert parse_time("2026-11-27 10:15:03.123456789 +0000 UTC") == expected
    assert parse_time("") is None
    assert parse_time("not a date") is None


def test_position_row():
    msg = position_message(261000001, "TEST", NOW, 54.5, 18.6, 10, 90)
    row = to_bronze_row(json.dumps(msg).encode(), NOW)
    assert row["message_type"] == "PositionReport"
    assert row["mmsi"] == 261000001
    assert row["ts_utc"] == NOW
    assert json.loads(row["raw"]) == msg


def test_static_row():
    row = to_bronze_row(json.dumps(static_message(261000001, "TEST", NOW, 70, 120)), NOW)
    assert row["message_type"] == "ShipStaticData"


def test_other_messages_are_skipped():
    assert to_bronze_row('{"MessageType": "SubscriptionConfirmation", "Message": {}}', NOW) is None
    assert to_bronze_row("not json", NOW) is None


def test_api_error_is_raised():
    with pytest.raises(ValueError):
        to_bronze_row('{"error": "Api Key Is Not Valid"}', NOW)
