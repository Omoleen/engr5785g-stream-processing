import os
import subprocess
import sys

import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StructField,
    StructType,
    TimestampType,
)

from src import config
from src.schemas import RECORD_SCHEMA

ALERT_SCHEMA = StructType(
    [
        StructField("patient_id", IntegerType(), False),
        StructField("window_start", TimestampType(), False),
        StructField("window_end", TimestampType(), False),
        StructField("avg_hr", DoubleType(), False),
    ]
)


def is_elevated(avg_hr, threshold):
    return avg_hr > threshold


def detect_consecutive(events, prior_end, threshold):
    """events: list of {window_start, window_end, avg_hr}, sorted by window_start.
    prior_end: end of the most recent elevated window seen in earlier batches, or None.
    Returns (alerts, new_last_end). An alert fires on any elevated window whose start
    equals the end of the immediately preceding elevated window (i.e. two in a row)."""
    alerts = []
    last_end = prior_end
    for event in sorted(events, key=lambda e: e["window_start"]):
        if is_elevated(event["avg_hr"], threshold):
            if last_end is not None and event["window_start"] == last_end:
                alerts.append(event)
            last_end = event["window_end"]
        else:
            last_end = None
    return alerts, last_end


def _flag_sustained(key, pdfs, state: GroupState):
    (patient_id,) = key
    # getOption is a property in pyspark 3.5; it returns the stored tuple or None.
    prior = state.getOption
    prior_end = prior[0] if prior else None

    events = []
    for pdf in pdfs:
        for _, row in pdf.iterrows():
            events.append(
                {
                    "window_start": row["window_start"].to_pydatetime(),
                    "window_end": row["window_end"].to_pydatetime(),
                    "avg_hr": float(row["avg_hr"]),
                }
            )

    alerts, last_end = detect_consecutive(events, prior_end, config.HR_THRESHOLD)
    state.update((last_end,))

    if not alerts:
        return
    yield pd.DataFrame(
        {
            "patient_id": [patient_id] * len(alerts),
            "window_start": [a["window_start"] for a in alerts],
            "window_end": [a["window_end"] for a in alerts],
            "avg_hr": [a["avg_hr"] for a in alerts],
        }
    )


STATE_SCHEMA = StructType([StructField("last_end", TimestampType(), True)])

# Spark 3.5 rejects applyInPandasWithState(append) directly after a windowed
# aggregation (one stateful op feeding another in append mode). Stage one writes
# the elevated windows to a watched dir; stage two reads them back as a fresh
# (stateless-input) stream and runs the per-patient stateful operator. An elevated
# row and an alert row share the same shape, so ALERT_SCHEMA serves both stages.


def build_query(spark):
    raw = spark.readStream.schema(RECORD_SCHEMA).json(str(config.STREAM_IN_DIR))

    windowed = (
        raw.withWatermark("event_time", config.WATERMARK_DELAY)
        .groupBy(
            F.window("event_time", config.WINDOW_DURATION),
            F.col("patient_id"),
        )
        .agg(F.avg("hr_bpm").alias("avg_hr"))
    )

    elevated = windowed.where(F.col("avg_hr") > config.HR_THRESHOLD).select(
        F.col("patient_id"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("avg_hr"),
    )

    return (
        elevated.writeStream.format("json")
        .outputMode("append")
        .option("path", str(config.ELEVATED_DIR))
        .option("checkpointLocation", str(config.CHECKPOINT_ELEVATED_DIR))
    )


def build_alert_query(spark):
    # detect_consecutive needs each patient's windows in event-time order; stage-1's
    # watermarked append output delivers them approximately so, and the watermark here
    # bounds how long per-patient state is retained.
    elevated = (
        spark.readStream.schema(ALERT_SCHEMA)
        .json(str(config.ELEVATED_DIR))
        .withWatermark("window_start", config.WATERMARK_DELAY)
    )

    alerts = elevated.groupBy("patient_id").applyInPandasWithState(
        _flag_sustained,
        outputStructType=ALERT_SCHEMA,
        stateStructType=STATE_SCHEMA,
        outputMode="append",
        timeoutConf=GroupStateTimeout.NoTimeout,
    )

    return (
        alerts.writeStream.format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("checkpointLocation", str(config.CHECKPOINT_ALERTS_DIR))
    )


def main():
    # java_home -v 17 treats the version as a floor, so it can return a newer JDK
    # (e.g. 25), which Spark 3.5.1 rejects (getSubject UnsupportedOperationException).
    # Verify the path is actually a 17 build before trusting it; else fall back to brew.
    java_home = subprocess.run(
        ["/usr/libexec/java_home", "-v", "17"], capture_output=True, text=True
    ).stdout.strip()
    if not (java_home and os.path.isdir(java_home) and "openjdk@17" in java_home):
        prefix = subprocess.run(
            ["brew", "--prefix", "openjdk@17"], capture_output=True, text=True
        ).stdout.strip()
        cand = os.path.join(prefix, "libexec", "openjdk.jdk", "Contents", "Home")
        java_home = cand if os.path.isdir(cand) else java_home
    if java_home:
        os.environ["JAVA_HOME"] = java_home

    # Pin Spark's Python workers to this interpreter; otherwise they may pick up a
    # different system Python (e.g. 3.14) and fail the driver/worker version check.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    config.STREAM_IN_DIR.mkdir(parents=True, exist_ok=True)
    config.ELEVATED_DIR.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("icu-sustained-hr-monitor")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    build_query(spark).start()
    build_alert_query(spark).start()
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
