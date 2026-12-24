"""Spark Structured Streaming metrics aggregation job for Adaptive Traffic Control.

Reads per-lane telemetry JSON records from Kafka topic `traffic.raw`,
computes tumbling-window indicators per (run_id, tls_id, approach) on
event_time with watermarking, and publishes aggregated JSON records to
Kafka topic `traffic.metrics` (key = tls_id).

Design rule: Spark only computes metrics; it never makes signal control decisions.
"""

from __future__ import annotations

import logging
import os
import shutil
import time
from dataclasses import dataclass
from typing import Mapping, Optional

logger = logging.getLogger("spark_metrics_job")

OUTPUT_COLUMNS = (
    "run_id",
    "tls_id",
    "approach",
    "window_start",
    "window_end",
    "sim_time_end",
    "queue_avg",
    "queue_max",
    "wait_avg",
    "speed_avg",
    "occ_avg",
    "veh_avg",
    "n_records",
    "last_ts_wall",
    "emitted_at",
)

ISO_UTC_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"


@dataclass(frozen=True)
class SparkJobConfig:
    """Runtime configuration loaded entirely from environment variables."""

    kafka_bootstrap: str = "kafka:9092"
    topic_raw: str = "traffic.raw"
    topic_metrics: str = "traffic.metrics"
    window_sec: int = 10
    watermark_sec: int = 2
    trigger_sec: int = 1
    starting_offsets: str = "latest"
    checkpoint_dir: str = "/tmp/spark-checkpoints/traffic-metrics"
    clean_checkpoint_on_start: bool = False
    emit_mode: str = "foreach_batch"  # "foreach_batch" | "direct"
    shuffle_partitions: int = 4
    app_name: str = "adaptive-traffic-metrics"
    spark_master: Optional[str] = None

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "SparkJobConfig":
        src = os.environ if env is None else env

        def _int(key: str, default: int) -> int:
            raw = src.get(key, "").strip()
            return int(raw) if raw else default

        def _bool(key: str, default: bool) -> bool:
            raw = src.get(key, "").strip().lower()
            if not raw:
                return default
            return raw in {"1", "true", "yes", "on"}

        run_id = src.get("RUN_ID", "").strip()
        base_checkpoint = src.get(
            "CHECKPOINT_DIR", "/tmp/spark-checkpoints/traffic-metrics"
        ).strip() or "/tmp/spark-checkpoints/traffic-metrics"
        if "{run_id}" in base_checkpoint:
            checkpoint_dir = base_checkpoint.format(run_id=run_id or "default")
        else:
            checkpoint_dir = base_checkpoint

        cfg = cls(
            kafka_bootstrap=src.get("KAFKA_BOOTSTRAP", "kafka:9092").strip() or "kafka:9092",
            topic_raw=src.get("TOPIC_RAW", "traffic.raw").strip() or "traffic.raw",
            topic_metrics=src.get("TOPIC_METRICS", "traffic.metrics").strip() or "traffic.metrics",
            window_sec=_int("WINDOW_SEC", 10),
            watermark_sec=_int("WATERMARK_SEC", 2),
            trigger_sec=_int("TRIGGER_SEC", 1),
            starting_offsets=src.get("STARTING_OFFSETS", "latest").strip() or "latest",
            checkpoint_dir=checkpoint_dir,
            clean_checkpoint_on_start=_bool("CLEAN_CHECKPOINT_ON_START", False),
            emit_mode=(src.get("EMIT_MODE", "foreach_batch").strip().lower() or "foreach_batch"),
            shuffle_partitions=_int("SPARK_SHUFFLE_PARTITIONS", 4),
            app_name=src.get("SPARK_APP_NAME", "adaptive-traffic-metrics").strip()
            or "adaptive-traffic-metrics",
            spark_master=src.get("SPARK_MASTER", "").strip() or None,
        )
        cfg.validate()
        return cfg

    def validate(self) -> None:
        if self.window_sec <= 0:
            raise ValueError(f"WINDOW_SEC must be > 0, got {self.window_sec}")
        if self.watermark_sec < 0:
            raise ValueError(f"WATERMARK_SEC must be >= 0, got {self.watermark_sec}")
        if self.trigger_sec <= 0:
            raise ValueError(f"TRIGGER_SEC must be > 0, got {self.trigger_sec}")
        if self.shuffle_partitions <= 0:
            raise ValueError(
                f"SPARK_SHUFFLE_PARTITIONS must be > 0, got {self.shuffle_partitions}"
            )
        if self.emit_mode not in {"foreach_batch", "direct"}:
            raise ValueError(
                f"EMIT_MODE must be 'foreach_batch' or 'direct', got {self.emit_mode!r}"
            )
        if self.starting_offsets not in {"latest", "earliest"} and not self.starting_offsets.startswith("{"):
            raise ValueError(
                f"STARTING_OFFSETS must be 'latest', 'earliest', or JSON offsets, got {self.starting_offsets!r}"
            )


def get_raw_schema():
    """Return the PySpark StructType matching the `traffic.raw` contract."""
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    # Numeric sensor fields use DoubleType so both integer and float JSON literals
    # deserialize without silently becoming null; queue_max is cast to int on output.
    return StructType(
        [
            StructField("run_id", StringType(), True),
            StructField("tls_id", StringType(), True),
            StructField("lane_id", StringType(), True),
            StructField("approach", StringType(), True),
            StructField("sim_time", DoubleType(), True),
            StructField("event_time", DoubleType(), True),
            StructField("ts_wall", DoubleType(), True),
            StructField("halting", DoubleType(), True),
            StructField("speed", DoubleType(), True),
            StructField("occupancy", DoubleType(), True),
            StructField("waiting", DoubleType(), True),
            StructField("veh", DoubleType(), True),
        ]
    )


def parse_raw_json(df, value_col: str = "value"):
    """Parse raw JSON payload strings into typed columns with UTC event_time."""
    from pyspark.sql import functions as F

    schema = get_raw_schema()
    parsed = (
        df.select(F.from_json(F.col(value_col).cast("string"), schema).alias("r"))
        .select("r.*")
        .withColumn("event_time", F.timestamp_seconds(F.col("event_time")))
        .filter(
            F.col("run_id").isNotNull()
            & F.col("tls_id").isNotNull()
            & F.col("approach").isNotNull()
            & F.col("event_time").isNotNull()
        )
    )
    return parsed


def aggregate_metrics(raw_df, window_sec: int, watermark_sec: int):
    """Compute tumbling-window traffic indicators per (run_id, tls_id, approach).

    Works identically on both streaming DataFrames (Kafka source) and batch
    DataFrames (unit tests without Kafka).
    """
    from pyspark.sql import functions as F

    window_duration = f"{window_sec} seconds"
    watermark_delay = f"{watermark_sec} seconds"

    grouped = (
        raw_df.withWatermark("event_time", watermark_delay)
        .groupBy(
            F.window(F.col("event_time"), window_duration),
            F.col("run_id"),
            F.col("tls_id"),
            F.col("approach"),
        )
        .agg(
            F.max("sim_time").alias("sim_time_end"),
            F.avg("halting").alias("queue_avg"),
            F.max("halting").cast("int").alias("queue_max"),
            F.avg("waiting").alias("wait_avg"),
            F.avg("speed").alias("speed_avg"),
            F.avg("occupancy").alias("occ_avg"),
            F.avg("veh").alias("veh_avg"),
            F.count(F.lit(1)).cast("long").alias("n_records"),
            F.max("ts_wall").alias("last_ts_wall"),
        )
    )

    return grouped.select(
        F.col("run_id"),
        F.col("tls_id"),
        F.col("approach"),
        F.expr("unix_millis(window.start)").alias("window_start"),
        F.expr("unix_millis(window.end)").alias("window_end"),
        F.col("sim_time_end"),
        F.col("queue_avg"),
        F.col("queue_max"),
        F.col("wait_avg"),
        F.col("speed_avg"),
        F.col("occ_avg"),
        F.col("veh_avg"),
        F.col("n_records"),
        F.col("last_ts_wall"),
    )


def attach_emitted_at(metrics_df, emitted_at: Optional[float] = None):
    """Attach `emitted_at` (epoch seconds float) to aggregated metrics."""
    from pyspark.sql import functions as F

    if emitted_at is not None:
        return metrics_df.withColumn("emitted_at", F.lit(float(emitted_at)))
    return metrics_df.withColumn(
        "emitted_at", F.unix_millis(F.current_timestamp()) / F.lit(1000.0)
    )


def to_kafka_payload(metrics_df):
    """Serialize metrics DataFrame into Kafka (key=tls_id, value=JSON) columns."""
    from pyspark.sql import functions as F

    return metrics_df.select(
        F.col("tls_id").cast("string").alias("key"),
        F.to_json(F.struct(*[F.col(c) for c in OUTPUT_COLUMNS])).alias("value"),
    )


def build_spark_session(config: SparkJobConfig):
    """Create a SparkSession configured for UTC timestamps and low-latency local streaming."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(config.app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
    )
    if config.spark_master:
        builder = builder.master(config.spark_master)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


def _make_foreach_batch_writer(config: SparkJobConfig):
    """Build a foreachBatch writer that stamps `emitted_at` after aggregation finishes."""

    def _write_batch(batch_df, batch_id: int) -> None:
        # Materialize the small aggregated micro-batch first so `time.time()`
        # captures actual aggregation/shuffle execution time before Kafka write.
        batch_df.persist()
        try:
            if batch_df.isEmpty():
                return

            emit_ts = time.time()
            payload_df = to_kafka_payload(attach_emitted_at(batch_df, emitted_at=emit_ts))
            (
                payload_df.write.format("kafka")
                .option("kafka.bootstrap.servers", config.kafka_bootstrap)
                .option("topic", config.topic_metrics)
                .save()
            )
            logger.info(
                "batch_id=%d emitted to %s at emitted_at=%.3f",
                batch_id,
                config.topic_metrics,
                emit_ts,
            )
        finally:
            batch_df.unpersist()

    return _write_batch


def run_streaming_job(config: SparkJobConfig) -> None:
    """Start the Structured Streaming query and block until termination."""
    if config.clean_checkpoint_on_start and os.path.exists(config.checkpoint_dir):
        logger.warning("Cleaning existing checkpoint directory: %s", config.checkpoint_dir)
        shutil.rmtree(config.checkpoint_dir, ignore_errors=True)

    spark = build_spark_session(config)

    kafka_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.kafka_bootstrap)
        .option("subscribe", config.topic_raw)
        .option("startingOffsets", config.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = parse_raw_json(kafka_raw, value_col="value")
    metrics_df = aggregate_metrics(
        parsed_df,
        window_sec=config.window_sec,
        watermark_sec=config.watermark_sec,
    )

    trigger_interval = f"{config.trigger_sec} seconds"

    if config.emit_mode == "foreach_batch":
        query = (
            metrics_df.writeStream.outputMode("append")
            .option("checkpointLocation", config.checkpoint_dir)
            .trigger(processingTime=trigger_interval)
            .foreachBatch(_make_foreach_batch_writer(config))
            .start()
        )
    else:
        payload_df = to_kafka_payload(attach_emitted_at(metrics_df, emitted_at=None))
        query = (
            payload_df.writeStream.format("kafka")
            .outputMode("append")
            .option("kafka.bootstrap.servers", config.kafka_bootstrap)
            .option("topic", config.topic_metrics)
            .option("checkpointLocation", config.checkpoint_dir)
            .trigger(processingTime=trigger_interval)
            .start()
        )

    logger.info(
        "Started streaming query: %s -> %s (window=%ds, watermark=%ds, trigger=%ds, emit_mode=%s, checkpoint=%s)",
        config.topic_raw,
        config.topic_metrics,
        config.window_sec,
        config.watermark_sec,
        config.trigger_sec,
        config.emit_mode,
        config.checkpoint_dir,
    )
    query.awaitTermination()


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    config = SparkJobConfig.from_env()
    run_streaming_job(config)


if __name__ == "__main__":
    main()
