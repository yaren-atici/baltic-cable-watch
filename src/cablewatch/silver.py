"""Bronze -> silver with Spark Structured Streaming on Delta tables.

Each run only reads what is new in bronze (the checkpoint remembers the last Delta version),
so it can run every few minutes like a micro batch.
"""

import logging

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from cablewatch import config

log = logging.getLogger(__name__)

VESSEL_SCHEMA = (
    "mmsi long, ts timestamp, name string, call_sign string, imo long, ship_type int, "
    "length_m int, draught_m double, destination string"
)


def json_field(path, message_types):
    # same field sits under a different key for each message type
    return F.coalesce(*[F.get_json_object("raw", f"$.Message.{t}.{path}") for t in message_types])


def in_baltic(lat, lon):
    inside = F.lit(False)
    for lat_min, lon_min, lat_max, lon_max in config.BALTIC_BOXES:
        inside = inside | (lat.between(lat_min, lat_max) & lon.between(lon_min, lon_max))
    return inside


def clean_positions(bronze):
    types = config.POSITION_TYPES

    df = (
        bronze.filter(F.col("message_type").isin(types))
        .select(
            F.col("mmsi"),
            F.col("ts_utc").alias("ts"),
            json_field("Latitude", types).cast("double").alias("lat"),
            json_field("Longitude", types).cast("double").alias("lon"),
            json_field("Sog", types).cast("double").alias("sog"),
            json_field("Cog", types).cast("double").alias("cog"),
            json_field("TrueHeading", types).cast("int").alias("heading"),
            json_field("NavigationalStatus", types).cast("int").alias("nav_status"),
            F.col("message_type"),
            F.col("received_at"),
        )
        # 102.3 kn, 360 deg and 511 mean "not available" in AIS
        .withColumn("sog", F.when(F.col("sog") < 102.2, F.col("sog")))
        .withColumn("cog", F.when(F.col("cog") < 360, F.col("cog")))
        .withColumn("heading", F.when(F.col("heading") < 360, F.col("heading")))
        .filter(F.col("mmsi").between(100_000_000, 999_999_999))
        .filter(in_baltic(F.col("lat"), F.col("lon")))
        .filter(F.col("ts").isNotNull())
    )
    return df


def clean_vessels(bronze):
    df = (
        bronze.filter(F.col("message_type").isin(config.STATIC_TYPES))
        .select(
            F.col("mmsi"),
            F.col("ts_utc").alias("ts"),
            F.coalesce(
                F.get_json_object("raw", "$.Message.ShipStaticData.Name"),
                F.get_json_object("raw", "$.Message.StaticDataReport.ReportA.Name"),
                F.get_json_object("raw", "$.MetaData.ShipName"),
            ).alias("name"),
            F.coalesce(
                F.get_json_object("raw", "$.Message.ShipStaticData.CallSign"),
                F.get_json_object("raw", "$.Message.StaticDataReport.ReportB.CallSign"),
            ).alias("call_sign"),
            F.get_json_object("raw", "$.Message.ShipStaticData.ImoNumber").cast("long").alias("imo"),
            F.coalesce(
                F.get_json_object("raw", "$.Message.ShipStaticData.Type"),
                F.get_json_object("raw", "$.Message.StaticDataReport.ReportB.ShipType"),
            ).cast("int").alias("ship_type"),
            (
                F.coalesce(
                    F.get_json_object("raw", "$.Message.ShipStaticData.Dimension.A"),
                    F.get_json_object("raw", "$.Message.StaticDataReport.ReportB.Dimension.A"),
                ).cast("int")
                + F.coalesce(
                    F.get_json_object("raw", "$.Message.ShipStaticData.Dimension.B"),
                    F.get_json_object("raw", "$.Message.StaticDataReport.ReportB.Dimension.B"),
                ).cast("int")
            ).alias("length_m"),
            F.get_json_object("raw", "$.Message.ShipStaticData.MaximumStaticDraught").cast("double").alias("draught_m"),
            F.get_json_object("raw", "$.Message.ShipStaticData.Destination").alias("destination"),
        )
        .withColumn("name", F.trim(F.regexp_replace("name", "@+", "")))
        .withColumn("destination", F.trim(F.regexp_replace("destination", "@+", "")))
        .withColumn("imo", F.when(F.col("imo") > 0, F.col("imo")))
        .filter(F.col("mmsi").between(100_000_000, 999_999_999))
    )
    return df


def rows_read(query, name):
    query.awaitTermination()
    rows = sum(p["numInputRows"] for p in query.recentProgress)
    log.info("silver %s: %d new bronze rows read", name, rows)
    return rows


def write_positions(df):
    query = (
        df.withColumn("date", F.to_date("ts"))
        .withWatermark("ts", "2 hours")
        .dropDuplicatesWithinWatermark(["mmsi", "ts"])
        .writeStream.format("delta")
        .option("checkpointLocation", str(config.CHECKPOINT_DIR / "positions"))
        .partitionBy("date")
        .trigger(availableNow=True)
        .start(str(config.SILVER_DIR / "positions"))
    )
    return query


def merge_vessels(batch, batch_id):
    # one row per vessel, only replaced by newer static data
    latest = (
        batch.withColumn("n", F.row_number().over(Window.partitionBy("mmsi").orderBy(F.col("ts").desc())))
        .filter("n = 1")
        .drop("n")
    )
    path = str(config.SILVER_DIR / "vessels")
    spark = batch.sparkSession
    if not DeltaTable.isDeltaTable(spark, path):
        latest.write.format("delta").save(path)
        return
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(latest.alias("s"), "t.mmsi = s.mmsi")
        .whenMatchedUpdateAll(condition="s.ts > t.ts")
        .whenNotMatchedInsertAll()
        .execute()
    )


def write_vessels(df):
    query = (
        df.writeStream.foreachBatch(merge_vessels)
        .option("checkpointLocation", str(config.CHECKPOINT_DIR / "vessels"))
        .trigger(availableNow=True)
        .start()
    )
    return query


def ensure_vessels_table(spark):
    # dbt reads silver/vessels, the table has to exist even before the first static message
    path = str(config.SILVER_DIR / "vessels")
    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], VESSEL_SCHEMA).write.format("delta").save(path)


def build_silver(spark=None):
    from cablewatch.spark import get_spark

    spark = spark or get_spark()
    # delta reads its log with 50 tasks by default, too many for a small local table
    spark.conf.set("spark.databricks.delta.snapshotPartitions", "4")
    if not DeltaTable.isDeltaTable(spark, str(config.BRONZE_DIR)):
        raise RuntimeError("no bronze table yet, start the stream or run the demo")

    bronze = spark.readStream.format("delta").load(str(config.BRONZE_DIR))
    # start both queries first so they run at the same time, then wait for both
    positions_query = write_positions(clean_positions(bronze))
    vessels_query = write_vessels(clean_vessels(bronze))
    positions = rows_read(positions_query, "positions")
    vessels = rows_read(vessels_query, "vessels")
    ensure_vessels_table(spark)
    return positions, vessels


def optimize_tables(spark=None):
    # streaming makes many small files, compact them and delete old ones after 7 days
    from cablewatch.spark import get_spark

    spark = spark or get_spark()
    for path in [config.BRONZE_DIR, config.SILVER_DIR / "positions", config.SILVER_DIR / "vessels"]:
        if DeltaTable.isDeltaTable(spark, str(path)):
            table = DeltaTable.forPath(spark, str(path))
            table.optimize().executeCompaction()
            table.vacuum()
            log.info("optimized %s", path.name)
