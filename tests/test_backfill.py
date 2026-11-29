import csv
import zipfile
from datetime import datetime, timezone

import duckdb
import pandas as pd

from cablewatch import backfill, config, sample_data, weather
from cablewatch.ais import parse_time
from cablewatch.sample_data import ANCHOR_DRAG_MMSI, DARK_MMSI, LOITER_MMSI

END = datetime(2025, 2, 12, 20, 0, tzinfo=timezone.utc)
DAY = "2025-02-12"


def danish_row(msg):
    # the sample messages written like a line of the danish csv
    kind = msg["MessageType"]
    body = msg["Message"][kind]
    ts = parse_time(msg["MetaData"]["time_utc"]).strftime("%d/%m/%Y %H:%M:%S")
    row = dict.fromkeys(backfill.COLUMNS, "")
    row.update(ts=ts, mmsi=body["UserID"], mobile_type="Class B" if "ClassB" in kind else "Class A")
    if kind == "ShipStaticData":
        row.update(name=body["Name"].rstrip("@"), ship_type="Cargo", a=body["Dimension"]["A"],
                   b=body["Dimension"]["B"], lat="", lon="")
    else:
        status = {0: "Under way using engine", 1: "At anchor", 5: "Moored"}
        row.update(lat=body["Latitude"], lon=body["Longitude"], sog=body["Sog"], cog=body["Cog"],
                   heading=body["TrueHeading"], nav_status=status.get(body.get("NavigationalStatus"), "Unknown value"))
    return row


def make_zip(folder):
    folder.mkdir(parents=True)
    csv_path = folder / f"aisdk-{DAY}.csv"
    with open(csv_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=backfill.COLUMNS)
        writer.writeheader()
        for msg in sample_data.generate_messages(end=END):
            writer.writerow(danish_row(msg))
    with zipfile.ZipFile(folder / f"aisdk-{DAY}.zip", "w") as z:
        z.write(csv_path, csv_path.name)
    csv_path.unlink()


def test_backfill_finds_the_scripted_events(data_dir, monkeypatch):
    sample_data.write_sample_infra()
    make_zip(data_dir / "history")
    # no internet in tests, calm wind instead of the archive
    monkeypatch.setattr(weather, "wind_for_days", lambda start, end: pd.DataFrame(columns=weather.COLUMNS))

    rows = backfill.run_backfill(DAY)

    gold = (data_dir / "history" / DAY / "gold" / "fct_events.parquet").as_posix()
    events = dict(duckdb.sql(f"select mmsi, event_type from '{gold}'").fetchall())
    assert events == {LOITER_MMSI: "loitering", ANCHOR_DRAG_MMSI: "anchor_drag", DARK_MMSI: "ais_gap"}
    assert sum(r[2] for r in rows) == 3
    # the history day has its own folder and the csv is removed after loading
    assert config.DATA_DIR == data_dir / "history" / DAY
    assert not list((data_dir / "history" / DAY).glob("*.csv"))
