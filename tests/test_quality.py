from datetime import datetime, timedelta, timezone

import pandas as pd
from deltalake import write_deltalake

from cablewatch import config
from cablewatch.quality import failed_errors, run_checks


def write_positions(rows):
    write_deltalake(str(config.SILVER_DIR / "positions"), pd.DataFrame(rows))


START = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(hours=1)


def position(mmsi, minute, lat=54.5, lon=18.6, sog=10.0):
    ts = START + timedelta(minutes=minute)
    return {"mmsi": mmsi, "ts": ts, "lat": lat, "lon": lon, "sog": sog}


def test_clean_data_passes(data_dir):
    write_positions([position(261000001, m, lat=54.5 + m * 0.001) for m in range(30)])
    assert failed_errors(run_checks()) == []


def test_duplicates_fail(data_dir):
    write_positions([position(261000001, 1), position(261000001, 1)])
    failed = [c[0] for c in failed_errors(run_checks())]
    assert "no_duplicates" in failed


def test_bad_values_fail(data_dir):
    norway = {"lat": 63.0, "lon": 10.0}  # inside the big rectangle but not the Baltic
    write_positions([position(12345, 1), position(261000001, 2, **norway), position(261000002, 3, sog=150)])
    failed = {c[0] for c in failed_errors(run_checks())}
    assert {"valid_mmsi", "inside_baltic", "valid_speed"} <= failed


def test_position_jumps_are_a_warning(data_dir):
    write_positions([position(261000001, 1), position(261000001, 2, lat=55.5)])
    checks = {c[0]: c for c in run_checks()}
    assert checks["few_position_jumps"][1] is False
    assert checks["few_position_jumps"][2] == "warning"
