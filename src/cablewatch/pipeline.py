"""Command line entry point.

    cablewatch produce   aisstream websocket -> kafka
    cablewatch stream    kafka -> bronze delta table (spark structured streaming)
    cablewatch infra     download cables, pipelines and ports
    cablewatch run       silver -> checks -> weather -> dbt -> export (one micro batch)
    cablewatch step X    only one step of the batch, Airflow runs them one by one
    cablewatch replay    send sample messages through kafka (test without an API key)
    cablewatch demo      everything with sample data, no kafka needed
    cablewatch rebuild   delete silver and rebuild it from bronze (after a change in the cleaning rules)
    cablewatch optimize  compact the delta tables and remove old files
    cablewatch migrate   move the old bronze parquet files into the delta table (one time)
    cablewatch backfill D  the same batch steps on one past day of danish AIS data (e.g. 2025-02-12)
"""

import argparse
import json
import logging
import shutil
import time

from cablewatch import config, metrics

log = logging.getLogger("cablewatch")


def run_dbt():
    from dbt.cli.main import dbtRunner

    args = ["build", "--project-dir", str(config.DBT_DIR), "--profiles-dir", str(config.DBT_DIR)]
    result = dbtRunner().invoke(args)
    if not result.success:
        raise RuntimeError("dbt build failed")


def step_silver():
    from cablewatch.silver import build_silver

    if not (config.INFRA_DIR / "infra_points.parquet").exists():
        raise RuntimeError("no infrastructure data, run `cablewatch infra` first")
    build_silver()


def step_checks():
    from cablewatch.quality import failed_errors, run_checks

    checks = run_checks()
    for name, passed, level, message in checks:
        log.info("[%s] %s: %s", "ok" if passed else level, name, message)
    if failed_errors(checks):
        raise RuntimeError("quality checks failed, gold layer not updated")
    return {"checks": checks}


def step_weather():
    from cablewatch.weather import update_weather

    update_weather()


def step_export():
    from cablewatch.export import export_gold

    export_gold()
    log.info("gold tables saved to %s", config.GOLD_DIR)
    return {"events": count_events()}


def step_optimize(min_age_min=60):
    from cablewatch.silver import optimize_tables

    # the batch runs every 5 minutes, compacting once an hour is enough
    marker = config.DATA_DIR / ".last_optimize"
    if marker.exists() and time.time() - marker.stat().st_mtime < min_age_min * 60:
        log.info("optimized less than %d minutes ago, skipping", min_age_min)
        return
    optimize_tables()
    marker.touch()


def step_infra():
    from cablewatch.infra import load_infra

    lines, ports = load_infra()
    log.info("saved %d lines and %d ports", lines, ports)


STEPS = {
    "silver": step_silver,
    "checks": step_checks,
    "weather": step_weather,
    "dbt": run_dbt,
    "export": step_export,
    "optimize": step_optimize,
    "infra": step_infra,
}


def run_once():
    for name in ["silver", "checks", "weather", "dbt", "export"]:
        STEPS[name]()


def run_step(name):
    started = time.time()
    try:
        extra = STEPS[name]() or {}
    except Exception:
        metrics.push_step(name, ok=False, seconds=time.time() - started)
        raise
    metrics.push_step(name, ok=True, seconds=time.time() - started, **extra)


def count_events():
    import duckdb

    path = (config.GOLD_DIR / "fct_events.parquet").as_posix()
    return dict(duckdb.sql(f"select severity, count(*) from '{path}' group by 1").fetchall())


def rebuild_silver():
    # bronze keeps every raw message, so silver can always be built again
    shutil.rmtree(config.SILVER_DIR, ignore_errors=True)
    # only the silver checkpoints, the bronze one belongs to the stream
    for name in ["positions", "vessels"]:
        shutil.rmtree(config.CHECKPOINT_DIR / name, ignore_errors=True)
    log.info("silver deleted, the next run reads the whole bronze table again")


def migrate_bronze():
    from pyspark.sql import functions as F

    from cablewatch.spark import get_spark

    # before the delta version the writer saved plain parquet files here
    old = config.DATA_DIR / "bronze" / "ais"
    if any(old.glob("*.parquet")):
        df = get_spark().read.parquet(str(old)).withColumn("date", F.to_date("received_at"))
        rows = df.count()
        df.write.format("delta").mode("append").partitionBy("date").save(str(config.BRONZE_DIR))
        old.rename(old.with_name("ais_parquet_old"))
        log.info("moved %d old bronze rows to %s", rows, config.BRONZE_DIR)
    rebuild_silver()


def run_replay(speed):
    from cablewatch.producer import create_topic, make_producer
    from cablewatch.sample_data import generate_messages

    create_topic()
    producer = make_producer()
    messages = generate_messages()
    log.info("sending %d sample messages", len(messages))
    for i, msg in enumerate(messages):
        producer.produce(config.KAFKA_TOPIC, key=str(msg["MetaData"]["MMSI"]), value=json.dumps(msg))
        producer.poll(0)
        if speed and i % 100 == 0:
            time.sleep(100 / speed)
    producer.flush(30)


def run_demo():
    from cablewatch.sample_data import generate_messages, write_sample_bronze, write_sample_infra, write_sample_weather

    # demo data lives in its own folder, never next to live data
    config.set_data_dir(config.PROJECT_ROOT / "data_demo")
    if (config.BRONZE_DIR / "_delta_log").exists():
        log.info("demo data already there, running the pipeline again")
    else:
        # start clean, old demo folders were plain parquet
        shutil.rmtree(config.DATA_DIR, ignore_errors=True)
        write_sample_infra()
        write_sample_weather()
        count = write_sample_bronze(generate_messages())
        log.info("wrote %d sample messages to %s", count, config.BRONZE_DIR)
    run_once()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    parser = argparse.ArgumentParser(prog="cablewatch")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("produce")
    sub.add_parser("stream")
    sub.add_parser("infra")
    sub.add_parser("run")
    step = sub.add_parser("step")
    step.add_argument("name", choices=list(STEPS))
    replay = sub.add_parser("replay")
    replay.add_argument("--speed", type=int, default=500, help="messages per second, 0 = as fast as possible")
    sub.add_parser("demo")
    sub.add_parser("rebuild")
    sub.add_parser("optimize")
    sub.add_parser("migrate")
    backfill = sub.add_parser("backfill")
    backfill.add_argument("day", help="e.g. 2025-02-12")
    args = parser.parse_args()

    if args.command == "produce":
        from cablewatch.producer import run_producer
        run_producer()
    elif args.command == "stream":
        from cablewatch.stream import run_stream
        run_stream()
    elif args.command == "infra":
        step_infra()
    elif args.command == "run":
        run_once()
    elif args.command == "step":
        run_step(args.name)
    elif args.command == "replay":
        run_replay(args.speed)
    elif args.command == "demo":
        run_demo()
    elif args.command == "rebuild":
        rebuild_silver()
        run_once()
    elif args.command == "optimize":
        step_optimize(min_age_min=0)
    elif args.command == "migrate":
        migrate_bronze()
    elif args.command == "backfill":
        from cablewatch.backfill import run_backfill
        run_backfill(args.day)


if __name__ == "__main__":
    main()
