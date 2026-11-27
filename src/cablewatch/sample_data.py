"""Fake AIS traffic in the same format as aisstream, used for the demo, tests and CI.

Everything here is made up: the vessels, the cable and the pipeline.
"""

import json
import math
import random
from datetime import datetime, timedelta, timezone

import pandas as pd

from cablewatch import config
from cablewatch.infra import points_from_lines

# a few vessels have a scripted behaviour so the tests know what to expect
SILENT_MMSI = 261000104  # normal vessel that stops sending 80 min before the end
LOITER_MMSI = 261000016
ANCHOR_DRAG_MMSI = 261000017
DARK_MMSI = 261000018
PORT_MMSI = 261000019

SAMPLE_CABLE = [(54.70, 17.60), (54.95, 18.40), (55.20, 19.20)]
SAMPLE_PIPELINE = [(54.55, 19.40), (55.00, 19.10), (55.60, 18.70)]
SAMPLE_PORT = (54.40, 18.67)

HOURS = 6
STEP_S = 60


def time_utc(ts):
    return ts.strftime("%Y-%m-%d %H:%M:%S.000000000 +0000 UTC")


def position_message(mmsi, name, ts, lat, lon, sog, cog, nav_status=0, class_b=False):
    msg_type = "StandardClassBPositionReport" if class_b else "PositionReport"
    body = {"UserID": mmsi, "Latitude": round(lat, 6), "Longitude": round(lon, 6),
            "Sog": round(sog, 1), "Cog": round(cog, 1), "TrueHeading": int(cog) % 360, "Valid": True}
    if not class_b:
        body["NavigationalStatus"] = nav_status
    return {
        "MessageType": msg_type,
        "MetaData": {"MMSI": mmsi, "MMSI_String": str(mmsi), "ShipName": name,
                     "latitude": lat, "longitude": lon, "time_utc": time_utc(ts)},
        "Message": {msg_type: body},
    }


def static_message(mmsi, name, ts, ship_type, length_m):
    return {
        "MessageType": "ShipStaticData",
        "MetaData": {"MMSI": mmsi, "MMSI_String": str(mmsi), "ShipName": name, "time_utc": time_utc(ts)},
        "Message": {"ShipStaticData": {
            "UserID": mmsi, "Name": name.ljust(20, "@"), "CallSign": f"SP{mmsi % 10000:04d}",
            "ImoNumber": 9000000 + mmsi % 100000, "Type": ship_type,
            "Dimension": {"A": length_m - 20, "B": 20, "C": 10, "D": 10},
            "MaximumStaticDraught": 7.5, "Destination": "GDANSK",
        }},
    }


def offset(lat, lon, metres, cog):
    dlat = metres * math.cos(math.radians(cog)) / 111_320
    dlon = metres * math.sin(math.radians(cog)) / (111_320 * math.cos(math.radians(lat)))
    return lat + dlat, lon + dlon


def move(lat, lon, sog, cog, seconds):
    return offset(lat, lon, sog * 1852 / 3600 * seconds, cog)


def bearing(lat1, lon1, lat2, lon2):
    dlon = math.radians(lon2 - lon1)
    p1, p2 = math.radians(lat1), math.radians(lat2)
    x = math.sin(dlon) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dlon)
    return math.degrees(math.atan2(x, y)) % 360


def normal_vessel(rng, mmsi, start):
    lat = rng.uniform(54.6, 55.5)
    lon = rng.uniform(17.0, 19.8)
    sog = rng.uniform(8, 14)
    cog = rng.uniform(0, 360)
    if mmsi == SILENT_MMSI:
        # slow and in a busy area, so other vessels keep sending around it
        lat, lon, sog, cog = 55.2, 18.2, 3.0, 90
    class_b = mmsi % 5 == 0
    name = f"SAMPLE VESSEL {mmsi % 100:02d}"
    rows = []
    for step in range(HOURS * 3600 // STEP_S):
        ts = start + timedelta(seconds=step * STEP_S)
        lat, lon = move(lat, lon, sog, cog, STEP_S)
        if mmsi == SILENT_MMSI and step * STEP_S >= (HOURS * 60 - 80) * 60:
            continue
        # turn back before leaving the area
        if not (54.4 < lat < 55.8 and 16.5 < lon < 20.2):
            cog = (cog + 180) % 360
        rows.append(position_message(mmsi, name, ts, lat, lon, sog + rng.uniform(-0.3, 0.3), cog, class_b=class_b))
    return rows, name


def scripted_vessel(mmsi, start):
    """Positions for the four vessels with a known behaviour."""
    rows = []
    name = f"SAMPLE VESSEL {mmsi % 100:02d}"
    on_cable = SAMPLE_CABLE[1]

    if mmsi == LOITER_MMSI:
        # comes to the cable, drifts on top of it for 90 min, then leaves
        lat, lon = on_cable[0] - 0.15, on_cable[1] - 0.10
        for step in range(HOURS * 3600 // STEP_S):
            ts = start + timedelta(seconds=step * STEP_S)
            minute = step * STEP_S / 60
            if minute < 120:
                cog = bearing(lat, lon, *on_cable)
                lat, lon = move(lat, lon, 10 if minute < 110 else 4, cog, STEP_S)
                sog = 10 if minute < 110 else 4
            elif minute < 210:
                sog, cog = 0.8, (minute * 12) % 360
                lat, lon = move(lat, lon, sog, cog, STEP_S)
            else:
                sog, cog = 11, 30
                lat, lon = move(lat, lon, sog, cog, STEP_S)
            rows.append(position_message(mmsi, name, ts, lat, lon, sog, cog))

    elif mmsi == ANCHOR_DRAG_MMSI:
        # anchored 1.2 km from the cable, then drags along it with the anchor down
        (lat1, lon1), (lat2, lon2) = SAMPLE_CABLE[1], SAMPLE_CABLE[2]
        cable_dir = bearing(lat1, lon1, lat2, lon2)
        lat, lon = offset(lat1 + (lat2 - lat1) * 0.4, lon1 + (lon2 - lon1) * 0.4, 1200, cable_dir + 90)
        for step in range(HOURS * 3600 // STEP_S):
            ts = start + timedelta(seconds=step * STEP_S)
            minute = step * STEP_S / 60
            if 240 <= minute < 285:
                sog, cog = 2.2, cable_dir
                lat, lon = move(lat, lon, sog, cog, STEP_S)
            else:
                sog, cog = 0.0, cable_dir
            rows.append(position_message(mmsi, name, ts, lat, lon, sog, cog, nav_status=1))

    elif mmsi == DARK_MMSI:
        # normal trip that crosses the pipeline, but sends nothing for 75 minutes
        lat, lon = 55.35, 18.30
        sog, cog = 11, 120
        for step in range(HOURS * 3600 // STEP_S):
            ts = start + timedelta(seconds=step * STEP_S)
            minute = step * STEP_S / 60
            lat, lon = move(lat, lon, sog, cog, STEP_S)
            if 120 <= minute < 195:
                continue
            rows.append(position_message(mmsi, name, ts, lat, lon, sog, cog))

    elif mmsi == PORT_MMSI:
        # slow moves inside the port, should never become an alert
        lat, lon = SAMPLE_PORT
        for step in range(HOURS * 3600 // STEP_S):
            ts = start + timedelta(seconds=step * STEP_S)
            wobble = 0.001 * math.sin(step / 10)
            rows.append(position_message(mmsi, name, ts, lat + wobble, lon, 1.0, 90, nav_status=5))

    return rows, name


def generate_messages(n_normal=60, seed=42, end=None):
    rng = random.Random(seed)
    end = end or datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(hours=HOURS)

    messages = []
    vessels = [(261000101 + i, "normal") for i in range(n_normal)]
    vessels += [(m, "scripted") for m in (LOITER_MMSI, ANCHOR_DRAG_MMSI, DARK_MMSI, PORT_MMSI)]

    for mmsi, kind in vessels:
        if kind == "normal":
            rows, name = normal_vessel(rng, mmsi, start)
        else:
            rows, name = scripted_vessel(mmsi, start)
        messages.extend(rows)
        ship_type = 70 if mmsi % 3 else 80
        for hour in range(0, HOURS, 2):
            messages.append(static_message(mmsi, name, start + timedelta(hours=hour), ship_type, 120 + mmsi % 80))

    # some bad data the pipeline has to handle
    bad = position_message(261000002, "SAMPLE VESSEL 02", end, 91.0, 181.0, 102.3, 360)
    messages.append(bad)
    messages.extend(messages[:20])  # duplicates

    messages.sort(key=lambda m: m["MetaData"]["time_utc"])
    return messages


def write_sample_bronze(messages):
    import pyarrow as pa
    from deltalake import write_deltalake

    from cablewatch.ais import parse_time, to_bronze_row

    rows = []
    for msg in messages:
        received_at = parse_time(msg["MetaData"]["time_utc"])
        row = to_bronze_row(json.dumps(msg), received_at)
        row["date"] = received_at.date()
        rows.append(row)

    schema = pa.schema([
        ("received_at", pa.timestamp("us", tz="UTC")),
        ("message_type", pa.string()),
        ("mmsi", pa.int64()),
        ("ts_utc", pa.timestamp("us", tz="UTC")),
        ("raw", pa.string()),
        ("date", pa.date32()),
    ])
    # several appends, like the stream would make
    for i in range(0, len(rows), 3000):
        table = pa.Table.from_pylist(rows[i:i + 3000], schema=schema)
        write_deltalake(str(config.BRONZE_DIR), table, mode="append", partition_by=["date"])
    return len(rows)


def write_sample_weather(end=None):
    from cablewatch.weather import COLUMNS, grid_points, save_wind

    # calm, except a storm in the first hour so the weather join can be tested
    end = (end or datetime.now(timezone.utc)).replace(minute=0, second=0, microsecond=0, tzinfo=None)
    rows = []
    for lat, lon in grid_points():
        for h in range(HOURS + 2):
            hour = end - timedelta(hours=h)
            wind = 18.0 if h == HOURS else 6.0
            rows.append([lat, lon, hour, wind, wind * 1.4])
    save_wind(pd.DataFrame(rows, columns=COLUMNS))


def write_sample_infra():
    lines = [
        {"infra_id": "sample_cable_a", "name": "Sample cable A (test data)", "kind": "telecom cable",
         "source": "sample", "path": [[lon, lat] for lat, lon in SAMPLE_CABLE]},
        {"infra_id": "sample_pipeline_b", "name": "Sample pipeline B (test data)", "kind": "pipeline",
         "source": "sample", "path": [[lon, lat] for lat, lon in SAMPLE_PIPELINE]},
    ]
    ports = pd.DataFrame([{"port_id": "sample_port", "name": "Sample port (test data)",
                           "lat": SAMPLE_PORT[0], "lon": SAMPLE_PORT[1]}])
    config.INFRA_DIR.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(lines).to_parquet(config.INFRA_DIR / "infra_lines.parquet", index=False)
    points_from_lines(lines).to_parquet(config.INFRA_DIR / "infra_points.parquet", index=False)
    ports.to_parquet(config.INFRA_DIR / "ports.parquet", index=False)
