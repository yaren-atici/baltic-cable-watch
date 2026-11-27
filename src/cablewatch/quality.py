"""Checks on the silver layer before anything goes to gold.

Each check returns (name, passed, level, message). If an "error" check fails the pipeline stops.
"""

import duckdb
from deltalake import DeltaTable

from cablewatch import config


def run_checks(max_age_min=30):
    con = duckdb.connect()
    con.execute("set TimeZone = 'UTC'")
    # deltalake gives only the files of the current table version
    con.register("positions", DeltaTable(str(config.SILVER_DIR / "positions")).to_pyarrow_dataset())
    in_baltic = " or ".join(
        f"(lat between {a} and {c} and lon between {b} and {d})" for a, b, c, d in config.BALTIC_BOXES
    )

    def one(sql):
        return con.execute(sql).fetchone()[0]

    checks = []

    rows = one("select count(*) from positions")
    checks.append(("has_rows", rows > 0, "error", f"{rows} positions"))

    dupes = one("select count(*) - count(distinct (mmsi, ts)) from positions")
    checks.append(("no_duplicates", dupes == 0, "error", f"{dupes} duplicate positions"))

    outside = one(f"select count(*) from positions where not ({in_baltic})")
    checks.append(("inside_baltic", outside == 0, "error", f"{outside} positions outside the area"))

    bad_mmsi = one("select count(*) from positions where mmsi not between 100000000 and 999999999")
    checks.append(("valid_mmsi", bad_mmsi == 0, "error", f"{bad_mmsi} invalid MMSI"))

    bad_sog = one("select count(*) from positions where sog < 0 or sog > 102.2")
    checks.append(("valid_speed", bad_sog == 0, "error", f"{bad_sog} impossible speeds"))

    # jumps faster than 60 kn between two messages usually mean a wrong position
    jumps = con.execute("""
        with steps as (
            select
                lat, lon, ts,
                lag(lat) over w as prev_lat,
                lag(lon) over w as prev_lon,
                lag(ts) over w as prev_ts
            from positions
            window w as (partition by mmsi order by ts)
        )
        select
            count(*) filter (where
                2 * 6371000 * asin(sqrt(
                    pow(sin(radians(lat - prev_lat) / 2), 2)
                    + cos(radians(prev_lat)) * cos(radians(lat)) * pow(sin(radians(lon - prev_lon) / 2), 2)
                )) / 1852
                / greatest(epoch(ts - prev_ts) / 3600, 1 / 3600) > 60
            ),
            count(*)
        from steps
        where prev_ts is not null
    """).fetchone()
    share = jumps[0] / jumps[1] if jumps[1] else 0
    checks.append(("few_position_jumps", share < 0.01, "warning", f"{share:.2%} of steps faster than 60 kn"))

    age = one("select date_diff('minute', max(ts), now()) from positions")
    is_fresh = age is not None and age <= max_age_min
    checks.append(("fresh_data", is_fresh, "warning", f"newest position is {age} min old"))

    return checks


def failed_errors(checks):
    return [c for c in checks if not c[1] and c[2] == "error"]
