"""
Batch job: read the supplied parquet sample (or any historical parquet/Delta
input) and produce the three QoS output tables.
# ---------------------------------------------------------------------------
# Author: Vishal Bule
# ----------------------------------------------------------------------------

Run:
    python -m processor.batch.job --input /data/silver --output /data/gold
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processor.common.transforms import (
    normalize, per_viewer_metrics, per_content_metrics, per_quality_metrics,
)

log = logging.getLogger("batch")


def build_spark(app_name: str = "hive-qos-batch") -> SparkSession:
    """Construct a Spark session with Delta enabled."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        .getOrCreate()
    )


def run(input_path: str, output_path: str) -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    log.info("Reading %s", input_path)

    # The supplied sample is partitioned parquet; either read as Delta if the
    # _delta_log is present, else as raw parquet with partition discovery.
    try:
        df = spark.read.format("delta").load(input_path)
        log.info("Read as Delta table")
    except Exception:
        log.info("No Delta log present; falling back to parquet")
        df = spark.read.parquet(input_path)

    log.info("Input row count: %d", df.count())
    df.printSchema()

    df = normalize(df)

    viewer = per_viewer_metrics(df)
    content = per_content_metrics(viewer)
    quality = per_quality_metrics(df)

    # Gold is partitioned by eventDate (low-cardinality, time-pruned reads),
    # matching the eventDate partitioning of the Silver layer and the
    # partition-ownership design in ADR-002. eventDate is derived from
    # window_start, which every metric grain carries.
    viewer = viewer.withColumn("eventDate", F.to_date("window_start"))
    content = content.withColumn("eventDate", F.to_date("window_start"))
    quality = quality.withColumn("eventDate", F.to_date("window_start"))

    log.info("Writing qos_by_viewer")
    (viewer.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("eventDate")
        .save(f"{output_path}/qos_by_viewer"))

    log.info("Writing qos_by_content")
    (content.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("eventDate")
        .save(f"{output_path}/qos_by_content"))

    log.info("Writing qos_by_quality")
    (quality.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("eventDate")
        .save(f"{output_path}/qos_by_quality"))

    log.info("Done.")
    log.info("Sample qos_by_content output:")
    content.orderBy("window_start").show(20, truncate=False)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="path to parquet/Delta input")
    parser.add_argument("--output", required=True, help="path to output Delta tables root")
    args = parser.parse_args(argv)
    run(args.input, args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
