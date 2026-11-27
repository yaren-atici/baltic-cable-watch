"""Copies the gold tables to parquet files so the dashboard never locks the DuckDB file."""

import shutil

import duckdb

from cablewatch import config

GOLD_TABLES = ["fct_events", "mart_vessel_latest", "mart_infra_exposure", "mart_traffic_hourly", "dim_vessel"]


def export_gold():
    config.GOLD_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    for table in GOLD_TABLES:
        path = (config.GOLD_DIR / f"{table}.parquet").as_posix()
        con.execute(f"copy (select * from marts.{table}) to '{path}' (format parquet)")

    # last 12 hours of tracks for vessels with an event, to draw them on the map
    tracks = (config.GOLD_DIR / "event_tracks.parquet").as_posix()
    con.execute(f"""
        copy (
            select p.mmsi, p.ts, p.lat, p.lon, p.sog
            from intermediate.int_positions_enriched as p
            where p.mmsi in (select mmsi from marts.fct_events)
                and p.ts >= (select max(ts) from intermediate.int_positions_enriched) - interval '12 hours'
            order by p.mmsi, p.ts
        ) to '{tracks}' (format parquet)
    """)
    con.close()

    shutil.copy(config.INFRA_DIR / "infra_lines.parquet", config.GOLD_DIR / "infra_lines.parquet")
    return config.GOLD_DIR
