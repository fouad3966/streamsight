"""The Spark job: connects a source, the transformations and PostgreSQL.

This file is thin on purpose. The logic is in transforms.py.
"""

import argparse
import logging
import os
from collections.abc import Iterator
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from streamsight import store, transforms
from streamsight.config import Settings
from streamsight.zones import load_zones

log = logging.getLogger("streamsight.stream")


def create_session() -> SparkSession:
    return (
        SparkSession.builder.appName("streamsight")
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        # The default of 200 partitions is meant for clusters. Here it only adds
        # hundreds of tiny tasks to every micro-batch.
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "2"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_kafka(spark: SparkSession, bootstrap: str, topic: str) -> DataFrame:
    """Raw events from Kafka. Needs the spark-sql-kafka-0-10 connector."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 50_000)
        .load()
        .select(
            F.col("value").cast("string").alias("value"),
            F.col("timestamp").alias("ingest_time"),
            F.concat_ws("-", "topic", "partition", "offset").alias("source_ref"),
        )
    )


def read_files(spark: SparkSession, directory: str, files_per_batch: int = 1) -> DataFrame:
    """Raw events from JSON Lines files: used for tests and for running without Kafka."""
    return (
        spark.readStream.format("text")
        .option("maxFilesPerTrigger", files_per_batch)
        .load(directory)
        .select(
            "value",
            F.col("_metadata.file_modification_time").alias("ingest_time"),
            F.concat_ws("-", "_metadata.file_name", F.sha2("value", 256)).alias("source_ref"),
        )
    )


def _rows(batch: DataFrame, columns: tuple[str, ...]) -> Iterator[tuple[Any, ...]]:
    """Rows as tuples, with timestamps as text in UTC.

    Spark hands timestamps to Python as local times without a zone. PostgreSQL would then
    guess the zone, and on a machine that is not set to UTC every window would be shifted.
    """
    times = {name for name, kind in batch.dtypes if kind == "timestamp"}
    selected = [
        F.date_format(name, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias(name)
        if name in times
        else F.col(name)
        for name in columns
    ]
    return (tuple(row) for row in batch.select(*selected).toLocalIterator())


def run(raw: DataFrame, settings: Settings, once: bool) -> None:
    spark = raw.sparkSession
    database = store.Store(settings.database_url)
    database.create_tables()

    parsed = transforms.parse_events(raw, settings.max_future_seconds)
    metrics = transforms.build_metrics(
        parsed, load_zones(settings.zones_file), settings.window_seconds, settings.watermark_seconds
    )
    rejected = transforms.rejected_events(parsed)

    # Both outputs are small (a few rows per window), so the driver can write them.
    def save_metrics(batch: DataFrame, _batch_id: int) -> None:
        database.save_metrics(_rows(batch, store.METRIC_COLUMNS))

    def save_rejected(batch: DataFrame, _batch_id: int) -> None:
        database.save_rejected(_rows(batch, store.REJECTED_COLUMNS))

    trigger = {"availableNow": True} if once else {"processingTime": "2 seconds"}
    queries = [
        frame.writeStream.queryName(name)
        .outputMode("append")
        .option("checkpointLocation", f"{settings.checkpoint_dir}/{name}")
        .trigger(**trigger)
        .foreachBatch(save)
        .start()
        for name, frame, save in (
            ("metrics", metrics, save_metrics),
            ("rejected", rejected, save_rejected),
        )
    ]
    log.info("started %s", ", ".join(str(query.name) for query in queries))
    if once:
        for query in queries:
            query.awaitTermination()
    else:
        # If one query fails, the job stops with its error and Compose restarts it.
        spark.streams.awaitAnyTermination()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", help="read JSON Lines files here instead of Kafka")
    parser.add_argument("--once", action="store_true", help="process what is there, then stop")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    settings = Settings.from_env()
    spark = create_session()
    spark.sparkContext.setLogLevel("WARN")
    raw = (
        read_files(spark, args.input_dir)
        if args.input_dir
        else read_kafka(spark, settings.kafka_bootstrap, settings.kafka_topic)
    )
    run(raw, settings, args.once)


if __name__ == "__main__":
    main()
