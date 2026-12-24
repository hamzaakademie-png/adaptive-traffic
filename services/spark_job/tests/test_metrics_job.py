"""Kafka-free unit and batch-mode PySpark tests for `metrics_job.py`.

Runs the exact same parsing, tumbling-window aggregation, `emitted_at`
stamping, and Kafka JSON serialization functions used by the streaming job,
without requiring a running Kafka broker.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path

import pytest

# Allow running `pytest` from repo root or from `services/spark_job/`.
SPARK_JOB_DIR = Path(__file__).resolve().parents[1]
if str(SPARK_JOB_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_JOB_DIR))

from metrics_job import (  # noqa: E402
    OUTPUT_COLUMNS,
    SparkJobConfig,
    aggregate_metrics,
    attach_emitted_at,
    parse_raw_json,
    to_kafka_payload,
)


def _has_java() -> bool:
    if shutil.which("java"):
        return True
    java_home = os.environ.get("JAVA_HOME", "")
    if java_home and (Path(java_home) / "bin" / "java").exists():
        return True
    if java_home and (Path(java_home) / "bin" / "java.exe").exists():
        return True
    return False


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark", reason="pyspark is not installed")
    if not _has_java():
        pytest.skip("Java runtime (JDK/JRE) not found on PATH or JAVA_HOME")

    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-adaptive-traffic-metrics")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Pure-Python configuration tests (no JVM required)
# ---------------------------------------------------------------------------


def test_config_defaults():
    cfg = SparkJobConfig.from_env({})
    assert cfg.kafka_bootstrap == "kafka:9092"
    assert cfg.topic_raw == "traffic.raw"
    assert cfg.topic_metrics == "traffic.metrics"
    assert cfg.window_sec == 10
    assert cfg.watermark_sec == 2
    assert cfg.trigger_sec == 1
    assert cfg.emit_mode == "foreach_batch"


def test_config_env_overrides_and_run_id_checkpoint():
    cfg = SparkJobConfig.from_env(
        {
            "KAFKA_BOOTSTRAP": "localhost:9092",
            "TOPIC_RAW": "custom.raw",
            "TOPIC_METRICS": "custom.metrics",
            "WINDOW_SEC": "15",
            "WATERMARK_SEC": "3",
            "TRIGGER_SEC": "2",
            "RUN_ID": "s1_adaptive_seed2",
            "CHECKPOINT_DIR": "/tmp/ckpt/{run_id}",
            "CLEAN_CHECKPOINT_ON_START": "true",
            "EMIT_MODE": "direct",
            "SPARK_SHUFFLE_PARTITIONS": "8",
        }
    )
    assert cfg.kafka_bootstrap == "localhost:9092"
    assert cfg.topic_raw == "custom.raw"
    assert cfg.topic_metrics == "custom.metrics"
    assert cfg.window_sec == 15
    assert cfg.watermark_sec == 3
    assert cfg.trigger_sec == 2
    assert cfg.checkpoint_dir == "/tmp/ckpt/s1_adaptive_seed2"
    assert cfg.clean_checkpoint_on_start is True
    assert cfg.emit_mode == "direct"
    assert cfg.shuffle_partitions == 8


@pytest.mark.parametrize(
    "bad_env",
    [
        {"WINDOW_SEC": "0"},
        {"WATERMARK_SEC": "-1"},
        {"TRIGGER_SEC": "0"},
        {"EMIT_MODE": "invalid"},
        {"STARTING_OFFSETS": "random"},
    ],
)
def test_config_validation_rejects_invalid_values(bad_env):
    with pytest.raises(ValueError):
        SparkJobConfig.from_env(bad_env)


# ---------------------------------------------------------------------------
# Batch-mode PySpark aggregation tests (no Kafka required)
# ---------------------------------------------------------------------------


def test_batch_aggregation_matches_contract(spark):
    # Base epoch: 2026-12-06T12:00:00.000Z = 1796558400.0
    run_start = 1796558400.0
    sample_records = [
        # Window 1 [12:00:00, 12:00:10) — J1, approach N (2 lanes, 3 records)
        {
            "run_id": "s1_adaptive_seed1",
            "tls_id": "J1",
            "lane_id": "J1_N_0",
            "approach": "N",
            "sim_time": 1.0,
            "event_time": run_start + 1.0,
            "ts_wall": 1796558400.200,
            "halting": 4,
            "speed": 6.0,
            "occupancy": 20.0,
            "waiting": 10.0,
            "veh": 6,
        },
        {
            "run_id": "s1_adaptive_seed1",
            "tls_id": "J1",
            "lane_id": "J1_N_1",
            "approach": "N",
            "sim_time": 1.0,
            "event_time": run_start + 1.0,
            "ts_wall": 1796558400.250,
            "halting": 8,
            "speed": 4.0,
            "occupancy": 40.0,
            "waiting": 20.0,
            "veh": 10,
        },
        {
            "run_id": "s1_adaptive_seed1",
            "tls_id": "J1",
            "lane_id": "J1_N_0",
            "approach": "N",
            "sim_time": 9.0,
            "event_time": run_start + 9.0,
            "ts_wall": 1796558401.800,
            "halting": 12,
            "speed": 2.0,
            "occupancy": 60.0,
            "waiting": 30.0,
            "veh": 14,
        },
        # Window 1 [12:00:00, 12:00:10) — J1, approach E (1 record)
        {
            "run_id": "s1_adaptive_seed1",
            "tls_id": "J1",
            "lane_id": "J1_E_0",
            "approach": "E",
            "sim_time": 5.0,
            "event_time": run_start + 5.0,
            "ts_wall": 1796558401.000,
            "halting": 2,
            "speed": 10.0,
            "occupancy": 10.0,
            "waiting": 4.0,
            "veh": 3,
        },
        # Window 2 [12:00:10, 12:00:20) — J1, approach N (1 record)
        {
            "run_id": "s1_adaptive_seed1",
            "tls_id": "J1",
            "lane_id": "J1_N_0",
            "approach": "N",
            "sim_time": 10.0,
            "event_time": run_start + 10.0,
            "ts_wall": 1796558402.000,
            "halting": 15,
            "speed": 1.5,
            "occupancy": 75.0,
            "waiting": 45.0,
            "veh": 16,
        },
        # Window 1 [12:00:00, 12:00:10) — J2, approach S (separate junction)
        {
            "run_id": "s1_adaptive_seed1",
            "tls_id": "J2",
            "lane_id": "J2_S_0",
            "approach": "S",
            "sim_time": 3.0,
            "event_time": run_start + 3.0,
            "ts_wall": 1796558400.600,
            "halting": 0,
            "speed": 13.5,
            "occupancy": 5.0,
            "waiting": 0.0,
            "veh": 2,
        },
    ]

    raw_strings = [(json.dumps(rec),) for rec in sample_records]
    # Add malformed JSON and incomplete record to verify defensive filtering.
    raw_strings.append(("{not-valid-json",))
    raw_strings.append((json.dumps({"run_id": "s1_adaptive_seed1", "tls_id": "J1"}),))

    raw_df = spark.createDataFrame(raw_strings, ["value"])
    parsed_df = parse_raw_json(raw_df, value_col="value")
    metrics_df = aggregate_metrics(parsed_df, window_sec=10, watermark_sec=2)

    fixed_emit_ts = 1796558404.500
    with_emit_df = attach_emitted_at(metrics_df, emitted_at=fixed_emit_ts)
    payload_df = to_kafka_payload(with_emit_df)

    rows = payload_df.collect()
    assert len(rows) == 4

    by_key = {}
    for row in rows:
        data = json.loads(row["value"])
        assert row["key"] == data["tls_id"]
        assert tuple(data.keys()) == OUTPUT_COLUMNS
        by_key[(data["tls_id"], data["approach"], data["window_start"])] = data

    # Verify J1 / N / Window 1
    j1_n_w1 = by_key[("J1", "N", 1796558400000)]
    assert j1_n_w1["run_id"] == "s1_adaptive_seed1"
    assert j1_n_w1["window_end"] == 1796558410000
    assert j1_n_w1["sim_time_end"] == pytest.approx(9.0)
    assert j1_n_w1["queue_avg"] == pytest.approx(8.0)
    assert j1_n_w1["queue_max"] == 12
    assert isinstance(j1_n_w1["queue_max"], int)
    assert j1_n_w1["wait_avg"] == pytest.approx(20.0)
    assert j1_n_w1["speed_avg"] == pytest.approx(4.0)
    assert j1_n_w1["occ_avg"] == pytest.approx(40.0)
    assert j1_n_w1["veh_avg"] == pytest.approx(10.0)
    assert j1_n_w1["n_records"] == 3
    assert j1_n_w1["last_ts_wall"] == pytest.approx(1796558401.800)
    assert j1_n_w1["emitted_at"] == pytest.approx(fixed_emit_ts)

    # Verify J1 / N / Window 2 (sim_time=10.0 falls into [12:00:10, 12:00:20))
    j1_n_w2 = by_key[("J1", "N", 1796558410000)]
    assert j1_n_w2["window_end"] == 1796558420000
    assert j1_n_w2["queue_max"] == 15
    assert j1_n_w2["n_records"] == 1

    # Verify J1 / E / Window 1 and J2 / S / Window 1 exist separately
    assert ("J1", "E", 1796558400000) in by_key
    assert ("J2", "S", 1796558400000) in by_key
