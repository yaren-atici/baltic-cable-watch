"""Command line entry point.

    cablewatch produce   aisstream websocket -> kafka
    cablewatch stream    kafka -> bronze delta table (spark structured streaming)
    cablewatch infra     download cables, pipelines and ports
    cablewatch run       silver -> checks -> dbt -> export (one micro batch)
    cablewatch loop      run every few minutes
    cablewatch replay    send sample messages through kafka (test without an API key)
    cablewatch demo      everything with sample data, no kafka needed
    cablewatch rebuild   delete silver and rebuild it from bronze (after a change in the cleaning rules)
    cablewatch optimize  compact the delta tables and remove old files
    cablewatch migrate   move the old bronze parquet files into the delta table (one time)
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


def run_once():
    from cablewatch.export import export_gold
    from cablewatch.quality import failed_errors, run_checks
    from cablewatch.silver import build_silver
    from cablewatch.weather import update_weather

    if not (config.INFRA_DIR / "infra_points.parquet").exists():
        raise RuntimeError("no infrastructure data, run `cablewatch infra` first")

    build_silver()

    checks = run_checks()
    for name, passed, level, message in checks:
        log.info("[%s] %s: %s", "ok" if passed else level, name, message)
        metrics.CHECK_PASSED.labels(check=name).set(int(passed))
    if failed_errors(checks):
        raise RuntimeError("quality checks failed, gold layer not updated")

    update_weather()
    run_dbt()
    export_gold()
    log.info("gold tables saved to %s", config.GOLD_DIR)
    count_events()


def count_events():
    import duckdb

    path = (config.GOLD_DIR / "fct_events.parquet").as_posix()
    for severity, count in duckdb.sql(f"select severity, count(*) from '{path}' group by 1").fetchall():
        metrics.EVENTS.labels(severity=severity).set(count)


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


def run_loop(every_s):
    from cablewatch.silver import optimize_tables

    metrics.serve()
    last_optimize = time.time()
    while True:
        started = time.time()
        try:
            run_once()
            metrics.LAST_SUCCESS.set_to_current_time()
            if time.time() - last_optimize >= 3600:
                optimize_tables()
                last_optimize = time.time()
        except Exception as e:
            # keep the loop alive, the next run picks up the same files again
            log.error("run failed: %s", e)
            metrics.FAILURES.inc()
        metrics.RUN_SECONDS.set(time.time() - started)
        time.sleep(max(10, every_s - (time.time() - started)))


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
    loop = sub.add_parser("loop")
    loop.add_argument("--every", type=int, default=300, help="seconds between runs")
    replay = sub.add_parser("replay")
    replay.add_argument("--speed", type=int, default=500, help="messages per second, 0 = as fast as possible")
    sub.add_parser("demo")
    sub.add_parser("rebuild")
    sub.add_parser("optimize")
    sub.add_parser("migrate")
    args = parser.parse_args()

    if args.command == "produce":
        from cablewatch.producer import run_producer
        run_producer()
    elif args.command == "stream":
        from cablewatch.stream import run_stream
        run_stream()
    elif args.command == "infra":
        from cablewatch.infra import load_infra
        lines, ports = load_infra()
        log.info("saved %d lines and %d ports", lines, ports)
    elif args.command == "run":
        run_once()
    elif args.command == "loop":
        run_loop(args.every)
    elif args.command == "replay":
        run_replay(args.speed)
    elif args.command == "demo":
        run_demo()
    elif args.command == "rebuild":
        rebuild_silver()
        run_once()
    elif args.command == "optimize":
        from cablewatch.silver import optimize_tables
        optimize_tables()
    elif args.command == "migrate":
        migrate_bronze()


if __name__ == "__main__":
    main()
