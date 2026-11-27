"""Runs the whole batch part (spark + delta + checks + dbt + export) on the sample data."""

import duckdb
import pytest
from deltalake import DeltaTable

from cablewatch import config
from cablewatch.pipeline import run_once
from cablewatch.sample_data import (
    ANCHOR_DRAG_MMSI,
    DARK_MMSI,
    LOITER_MMSI,
    PORT_MMSI,
    SILENT_MMSI,
    generate_messages,
    write_sample_bronze,
    write_sample_infra,
    write_sample_weather,
)


@pytest.fixture(scope="module")
def gold(tmp_path_factory, spark):
    old = config.DATA_DIR
    config.set_data_dir(tmp_path_factory.mktemp("data"))
    write_sample_infra()
    write_sample_weather()
    write_sample_bronze(generate_messages())
    run_once()
    yield config.GOLD_DIR
    config.set_data_dir(old)


def query(gold, sql):
    return duckdb.sql(sql.replace("{gold}", gold.as_posix())).fetchall()


def test_expected_events(gold):
    events = dict(query(gold, "select mmsi, event_type from '{gold}/fct_events.parquet'"))
    assert events == {LOITER_MMSI: "loitering", ANCHOR_DRAG_MMSI: "anchor_drag", DARK_MMSI: "ais_gap"}


def test_vessel_in_port_is_not_flagged(gold):
    rows = query(gold, f"select * from '{{gold}}/fct_events.parquet' where mmsi = {PORT_MMSI}")
    assert rows == []


def test_silent_vessel_is_dark(gold):
    dark = [r[0] for r in query(gold, "select mmsi from '{gold}/mart_vessel_latest.parquet' where is_dark")]
    assert dark == [SILENT_MMSI]


def test_bad_rows_were_removed(gold):
    count = query(gold, "select count(*) from '{gold}/mart_vessel_latest.parquet' where lat > 66")
    assert count == [(0,)]


def test_second_run_reads_nothing_new(gold):
    from cablewatch.silver import build_silver

    assert build_silver() == (0, 0)


def test_merge_keeps_one_row_per_vessel(gold):
    table = DeltaTable(str(config.SILVER_DIR / "vessels")).to_pyarrow_dataset().to_table(columns=["mmsi"])
    mmsi = table.column("mmsi").to_pylist()
    assert len(mmsi) > 0
    assert len(mmsi) == len(set(mmsi))


def test_events_have_wind(gold):
    rows = query(gold, "select count(*), count(wind_ms) from '{gold}/fct_events.parquet'")
    assert rows[0][0] == rows[0][1]
