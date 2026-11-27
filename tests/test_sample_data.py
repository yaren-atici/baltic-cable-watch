from datetime import datetime, timezone

from cablewatch.sample_data import DARK_MMSI, generate_messages

END = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)


def test_sample_has_all_message_types():
    messages = generate_messages(n_normal=5)
    types = {m["MessageType"] for m in messages}
    assert {"PositionReport", "StandardClassBPositionReport", "ShipStaticData"} <= types


def test_dark_vessel_has_a_gap():
    times = sorted(m["MetaData"]["time_utc"] for m in generate_messages(n_normal=1)
                   if m["MetaData"]["MMSI"] == DARK_MMSI and m["MessageType"] == "PositionReport")
    assert 250 < len(times) < 360


def test_sample_is_repeatable():
    assert generate_messages(n_normal=2, end=END) == generate_messages(n_normal=2, end=END)
