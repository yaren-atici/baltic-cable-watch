import json
from datetime import datetime, timezone

from cablewatch.sample_data import position_message, static_message
from cablewatch.stream import parse_kafka

NOW = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)


def kafka_rows(spark, messages):
    rows = [(json.dumps(m).encode(), NOW) for m in messages]
    return spark.createDataFrame(rows, "value binary, timestamp timestamp")


def test_parse_kafka(spark):
    messages = [
        position_message(261000001, "T", NOW, 54.5, 18.6, 10, 90),
        static_message(261000002, "T", NOW, 70, 120),
        {"MessageType": "SubscriptionConfirmation"},
    ]
    rows = parse_kafka(kafka_rows(spark, messages)).collect()
    assert [(r.mmsi, r.message_type) for r in rows] == [(261000001, "PositionReport"), (261000002, "ShipStaticData")]
    assert rows[0].date.isoformat() == "2026-11-27"


def test_bad_time_falls_back_to_kafka_time(spark):
    msg = position_message(261000001, "T", NOW, 54.5, 18.6, 10, 90)
    msg["MetaData"]["time_utc"] = "not a time"
    row = parse_kafka(kafka_rows(spark, [msg])).collect()[0]
    assert row.ts_utc is not None
