"""Kafka -> bronze Delta table with Spark Structured Streaming.

Spark keeps the Kafka offsets in its checkpoint, so after a restart it goes on where it stopped.
"""

import logging
import time

from pyspark.sql import functions as F

from cablewatch import config, metrics

log = logging.getLogger(__name__)


def parse_kafka(df):
    value = F.col("value").cast("string")
    message_type = F.get_json_object(value, "$.MessageType")
    # MMSI is in MetaData, UserID inside the message is the backup
    mmsi = F.coalesce(
        F.get_json_object(value, "$.MetaData.MMSI"),
        *[F.get_json_object(value, f"$.Message.{t}.UserID") for t in config.POSITION_TYPES + config.STATIC_TYPES],
    )
    # "2026-11-27 10:15:03.123456789 +0000 UTC" -> first 19 characters
    # try_ versions give null instead of failing the whole stream on one bad message
    time_utc = F.substring(F.get_json_object(value, "$.MetaData.time_utc"), 1, 19)
    sent_at = F.try_to_timestamp(time_utc, F.lit("yyyy-MM-dd HH:mm:ss"))

    return (
        df.select(
            F.col("timestamp").alias("received_at"),
            message_type.alias("message_type"),
            mmsi.try_cast("long").alias("mmsi"),
            F.coalesce(sent_at, F.col("timestamp")).alias("ts_utc"),
            value.alias("raw"),
        )
        .filter(F.col("message_type").isin(config.POSITION_TYPES + config.STATIC_TYPES))
        .withColumn("date", F.to_date("received_at"))
    )


def update_metrics(query, last_seen):
    for progress in query.recentProgress:
        if progress["timestamp"] <= last_seen:
            continue
        last_seen = progress["timestamp"]
        rows = progress["numInputRows"]
        metrics.BRONZE_ROWS.inc(rows)
        # how many messages the slowest partition is behind
        lag = progress["sources"][0].get("metrics", {}).get("maxOffsetsBehindLatest")
        if lag is not None:
            metrics.CONSUMER_LAG.set(float(lag))
        if rows:
            log.info("batch %d: %d messages to bronze", progress["batchId"], rows)
    return last_seen


def run_stream(trigger_s=30):
    from cablewatch.spark import get_spark

    spark = get_spark("cablewatch-stream")
    metrics.serve()

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        # topic only keeps 24h, do not crash if old offsets are gone
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 100000)
        .load()
    )
    query = (
        parse_kafka(kafka)
        .writeStream.format("delta")
        .option("checkpointLocation", str(config.CHECKPOINT_DIR / "bronze"))
        .partitionBy("date")
        .trigger(processingTime=f"{trigger_s} seconds")
        .start(str(config.BRONZE_DIR))
    )
    log.info("streaming %s -> %s", config.KAFKA_TOPIC, config.BRONZE_DIR)

    last_seen = ""
    while query.isActive:
        last_seen = update_metrics(query, last_seen)
        time.sleep(10)
    # raises the error if the query died
    query.awaitTermination()
