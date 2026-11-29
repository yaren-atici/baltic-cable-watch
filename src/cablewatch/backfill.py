"""Runs the batch pipeline on one past day of AIS data from the Danish Maritime Authority (free, open data).

    cablewatch backfill 2025-02-12

The day gets its own folder (data/history/<day>), so it never mixes with the live data.
The files are not aisstream json but csv, so this writes the silver tables directly and then runs
the same quality checks, dbt models and export as the live pipeline.
"""

import logging
import shutil
import tempfile
import zipfile
from pathlib import Path

import duckdb
import requests
from deltalake import write_deltalake

from cablewatch import config

log = logging.getLogger(__name__)

URL = "http://aisdata.ais.dk/{year}/aisdk-{day}.zip"

# column order of the danish csv files
COLUMNS = [
    "ts", "mobile_type", "mmsi", "lat", "lon", "nav_status", "rot", "sog", "cog", "heading", "imo", "call_sign",
    "name", "ship_type", "cargo_type", "width", "length", "position_device", "draught", "destination", "eta",
    "source", "a", "b", "c", "d",
]

# the files have the text of the AIS codes, the dbt models use the numbers
NAV_STATUS = {
    "under way using engine": 0, "at anchor": 1, "not under command": 2, "restricted maneuverability": 3,
    "constrained by her draught": 4, "moored": 5, "aground": 6, "engaged in fishing": 7, "under way sailing": 8,
}
SHIP_TYPE = {
    "fishing": 30, "towing": 31, "towing long/wide": 32, "dredging": 33, "diving": 34, "military": 35,
    "sailing": 36, "pleasure": 37, "hsc": 40, "pilot": 50, "sar": 51, "tug": 52, "port tender": 53,
    "anti-pollution": 54, "law enforcement": 55, "medical": 58, "passenger": 60, "cargo": 70, "tanker": 80,
    "other": 90,
}

# class A ships send every few seconds, one position per 30 s is enough for the rules
# and it is closer to what the live stream gets
SAMPLE_SECONDS = 30


def case_sql(column, mapping):
    whens = " ".join(f"when '{text}' then {code}" for text, code in mapping.items())
    return f"case lower(trim({column})) {whens} end"


def download(day, folder):
    path = folder / f"aisdk-{day}.zip"
    if path.exists():
        return path
    folder.mkdir(parents=True, exist_ok=True)
    url = URL.format(year=day[:4], day=day)
    log.info("downloading %s (about 500 MB)", url)
    with requests.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with open(str(path) + ".part", "wb") as f:
            for chunk in response.iter_content(chunk_size=1 << 20):
                f.write(chunk)
    shutil.move(str(path) + ".part", path)
    return path


def unzip_csv(zip_path, folder):
    with zipfile.ZipFile(zip_path) as z:
        name = [n for n in z.namelist() if n.endswith(".csv")][0]
        if not (folder / name).exists():
            z.extract(name, folder)
    return folder / name


def load_csv(con, csv_path):
    # only the columns we use, already typed and roughly inside the area, so the table stays small
    names = ", ".join(f"'{c}'" for c in COLUMNS)
    lat_min, lon_min, lat_max, lon_max = config.BBOX
    con.execute(f"""
        create table raw as
        select
            try_cast(mmsi as bigint) as mmsi,
            try_strptime(ts, '%d/%m/%Y %H:%M:%S') as ts,
            mobile_type,
            try_cast(lat as double) as lat,
            try_cast(lon as double) as lon,
            try_cast(sog as double) as sog,
            try_cast(cog as double) as cog,
            try_cast(heading as int) as heading,
            nav_status,
            try_cast(imo as bigint) as imo,
            call_sign,
            name,
            ship_type,
            try_cast(a as int) + try_cast(b as int) as length_m,
            try_cast(draught as double) as draught_m,
            destination
        from read_csv('{csv_path.as_posix()}', header = true, all_varchar = true, names = [{names}])
        where mobile_type in ('Class A', 'Class B')
            and (name is not null or try_cast(lat as double) between {lat_min} and {lat_max}
                and try_cast(lon as double) between {lon_min} and {lon_max})
    """)
    log.info("%d rows in the csv", con.sql("select count(*) from raw").fetchall()[0][0])


def write_positions(con):
    in_baltic = " or ".join(
        f"(lat between {a} and {c} and lon between {b} and {d})" for a, b, c, d in config.BALTIC_BOXES
    )
    positions = con.sql(f"""
        with typed as (
            select
                mmsi, ts, lat, lon, sog, cog, heading,
                {case_sql('nav_status', NAV_STATUS)} as nav_status,
                case mobile_type when 'Class A' then 'PositionReport' else 'StandardClassBPositionReport' end
                    as message_type
            from raw
            where lat is not null
        ),

        clean as (
            select * from typed
            where mmsi between 100000000 and 999999999
                and ts is not null
                and ({in_baltic})
        ),

        -- the same message comes from several receivers, and one row per vessel per 30 s is kept
        sampled as (
            select *
            from clean
            qualify row_number() over (
                partition by mmsi, floor(epoch(ts) / {SAMPLE_SECONDS}) order by ts
            ) = 1
        )

        select
            mmsi,
            ts,
            lat,
            lon,
            case when sog < 102.2 then sog end as sog,
            case when cog < 360 then cog end as cog,
            case when heading < 360 then heading end as heading,
            nav_status,
            message_type,
            ts as received_at,
            ts::date as date
        from sampled
    """).fetch_arrow_table()
    save_delta(positions, "positions", partition_by=["date"])
    log.info("%d positions written to silver", positions.num_rows)


def write_vessels(con):
    # arg_max takes the value from the newest row of each vessel, much lighter than sorting all rows
    vessels = con.sql(f"""
        with latest as (
            select
                mmsi,
                max(ts) as ts,
                arg_max(name, ts) as name,
                arg_max(call_sign, ts) as call_sign,
                arg_max(imo, ts) as imo,
                arg_max(ship_type, ts) as ship_type,
                arg_max(length_m, ts) as length_m,
                arg_max(draught_m, ts) as draught_m,
                arg_max(destination, ts) as destination
            from raw
            where nullif(trim(name), '') is not null and mmsi between 100000000 and 999999999
            group by mmsi
        )

        select
            mmsi,
            ts,
            trim(name) as name,
            nullif(trim(call_sign), '') as call_sign,
            imo,
            {case_sql('ship_type', SHIP_TYPE)} as ship_type,
            length_m,
            draught_m,
            nullif(trim(destination), '') as destination
        from latest
    """).fetch_arrow_table()
    save_delta(vessels, "vessels")
    log.info("%d vessels written to silver", vessels.num_rows)


def save_delta(table, name, **options):
    # delta-rs breaks on big files in a docker folder shared with windows,
    # so the table is written inside the container first and then copied over
    local = Path(tempfile.gettempdir()) / "silver" / name
    shutil.rmtree(local, ignore_errors=True)
    write_deltalake(str(local), table, **options)
    target = config.SILVER_DIR / name
    shutil.rmtree(target, ignore_errors=True)
    shutil.copytree(local, target)
    shutil.rmtree(local)


def summary():
    path = (config.GOLD_DIR / "fct_events.parquet").as_posix()
    return duckdb.sql(f"""
        select event_type, severity, count(*) as events
        from '{path}'
        group by all
        order by all
    """).fetchall()


def run_backfill(day):
    from cablewatch.export import export_gold
    from cablewatch.pipeline import run_dbt, step_checks
    from cablewatch.weather import save_wind, wind_for_days

    live_infra = config.INFRA_DIR
    history = config.DATA_DIR / "history"
    zip_path = download(day, history)

    config.set_data_dir(history / day)
    # cables, pipelines and ports are the same as for the live data
    shutil.copytree(live_infra, config.INFRA_DIR, dirs_exist_ok=True)
    save_wind(wind_for_days(day, day))

    csv_path = unzip_csv(zip_path, config.DATA_DIR)
    # a database file instead of memory, duckdb can then write to disk when the day does not fit in ram
    db_path = Path(tempfile.gettempdir()) / "backfill.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("set TimeZone = 'UTC'")
    con.execute("set memory_limit = '2GB'")
    con.execute("set preserve_insertion_order = false")
    load_csv(con, csv_path)
    write_positions(con)
    write_vessels(con)
    con.close()
    csv_path.unlink()  # the csv is a few GB, the zip is kept
    db_path.unlink()

    step_checks()
    run_dbt()
    export_gold()

    rows = summary()
    for event_type, severity, events in rows:
        log.info("%s %s: %d", event_type, severity, events)
    return rows
