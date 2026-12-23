"""Adaptive Traffic Signal Control - Decision Service (Phase 5).

Consumes windowed approach metrics from Kafka (`traffic.metrics`), combines
N/S/E/W approaches per `(run_id, tls_id, window)`, evaluates rule-based
congestion levels with consecutive-window confirmation, hysteresis, and
minimum hold time (in simulation seconds), and emits signal plan changes:
  - CONTROL_MODE=adaptive -> `traffic.control` (applied by sumo-bridge)
  - CONTROL_MODE=fixed    -> `traffic.events`  (logged with applied=False)

The core aggregation and decision logic (`WindowAggregator`, `DecisionEngine`)
is completely decoupled from Kafka so it can be unit-tested deterministically.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

try:
    import yaml
except ImportError:  # pragma: no cover - optional fallback if PyYAML is absent
    yaml = None  # type: ignore[assignment]


logger = logging.getLogger("decision_service")

DEFAULT_APPROACHES: frozenset[str] = frozenset({"N", "S", "E", "W"})
NS_APPROACHES: frozenset[str] = frozenset({"N", "S"})
EW_APPROACHES: frozenset[str] = frozenset({"E", "W"})


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DecisionConfig:
    """Runtime thresholds, Kafka topics, and per-intersection settings."""

    control_mode: str = "adaptive"  # "adaptive" | "fixed"
    kafka_bootstrap: str = "kafka:9092"
    kafka_group_id: str = "decision-service"
    topic_metrics: str = "traffic.metrics"
    topic_control: str = "traffic.control"
    topic_events: str = "traffic.events"

    # Congestion thresholds (default values aligned with SOZLESME.md & Faz 5)
    q_low: float = 8.0
    wait_low: float = 30.0
    q_high: float = 20.0
    q_high_exit: float = 14.0
    wait_high: float = 60.0
    wait_high_exit: float = 42.0
    n_consec: int = 3
    min_hold_sec: float = 60.0

    # Cycle-scale smoothing & anti-flip-flop settings (defaults preserve single-window behavior)
    smoothing_windows: int = 1
    direction_ratio: float = 1.0
    flip_q_high: float = 0.0
    flip_ratio: float = 1.0

    # Window aggregation settings
    window_sec: float = 10.0
    window_flush_timeout_sec: float = 2.5
    queue_metric_field: str = "queue_avg"  # "queue_avg" | "queue_max"
    expected_approaches: dict[str, frozenset[str]] = field(default_factory=dict)
    approach_lane_counts: dict[str, dict[str, int]] = field(default_factory=dict)

    # Memory bound for long-running containers (distinct run_ids kept in state)
    max_tracked_runs: int = 50

    def __post_init__(self) -> None:
        if self.control_mode not in {"adaptive", "fixed"}:
            raise ValueError(f"Unsupported CONTROL_MODE: {self.control_mode!r}")
        if self.q_high_exit >= self.q_high:
            raise ValueError(
                f"Hysteresis requires q_high_exit ({self.q_high_exit}) < q_high ({self.q_high})"
            )
        if self.wait_high_exit >= self.wait_high:
            raise ValueError(
                f"Hysteresis requires wait_high_exit ({self.wait_high_exit}) < wait_high ({self.wait_high})"
            )
        if self.n_consec < 1:
            raise ValueError(f"n_consec must be >= 1, got {self.n_consec}")
        if self.min_hold_sec < 0:
            raise ValueError(f"min_hold_sec must be >= 0, got {self.min_hold_sec}")
        if self.smoothing_windows < 1:
            raise ValueError(f"smoothing_windows must be >= 1, got {self.smoothing_windows}")
        if self.direction_ratio < 1.0:
            raise ValueError(f"direction_ratio must be >= 1.0, got {self.direction_ratio}")
        if self.flip_q_high < 0.0:
            raise ValueError(f"flip_q_high must be >= 0.0, got {self.flip_q_high}")
        if self.flip_ratio < 1.0:
            raise ValueError(f"flip_ratio must be >= 1.0, got {self.flip_ratio}")
        if self.queue_metric_field not in {"queue_avg", "queue_max"}:
            raise ValueError(
                f"queue_metric_field must be 'queue_avg' or 'queue_max', got {self.queue_metric_field!r}"
            )

    def approaches_for(self, tls_id: str) -> frozenset[str]:
        """Return expected approaches for a given intersection."""
        return self.expected_approaches.get(tls_id, DEFAULT_APPROACHES)

    def lane_count_for(self, tls_id: str, approach: str) -> int:
        """Return number of lanes for `(tls_id, approach)` (defaults to 1)."""
        return self.approach_lane_counts.get(tls_id, {}).get(approach.upper(), 1)


def _extract_expected_approaches(raw_cfg: Mapping[str, Any]) -> dict[str, frozenset[str]]:
    """Extract per-TLS expected approaches from flexible config.yaml layouts."""
    result: dict[str, frozenset[str]] = {}

    # Layout A: intersections / junctions / tls as dict {J1: {approaches: [...]}}
    for section_key in ("intersections", "junctions", "tls", "traffic_lights"):
        section = raw_cfg.get(section_key)
        if isinstance(section, Mapping):
            for tls_id, info in section.items():
                if isinstance(info, Mapping):
                    approaches = info.get("approaches")
                    if isinstance(approaches, (list, tuple, set)) and approaches:
                        result[str(tls_id)] = frozenset(str(a).upper() for a in approaches)
                    elif isinstance(approaches, Mapping) and approaches:
                        # e.g., approaches: {N: [lane...], S: [...]}
                        result[str(tls_id)] = frozenset(str(a).upper() for a in approaches)
                    elif isinstance(info.get("lanes"), Mapping):
                        # e.g., lanes: {lane_id: "N"}
                        vals = {str(v).upper() for v in info["lanes"].values()}
                        if vals:
                            result[str(tls_id)] = frozenset(vals)
        elif isinstance(section, list):
            for item in section:
                if isinstance(item, Mapping) and "id" in item:
                    approaches = item.get("approaches")
                    if isinstance(approaches, (list, tuple, set)) and approaches:
                        result[str(item["id"])] = frozenset(
                            str(a).upper() for a in approaches
                        )

    return result


def _extract_approach_lane_counts(raw_cfg: Mapping[str, Any]) -> dict[str, dict[str, int]]:
    """Extract per-TLS approach lane counts so per-lane Spark averages scale to total vehicles."""
    result: dict[str, dict[str, int]] = {}
    for section_key in ("intersections", "junctions", "tls", "traffic_lights"):
        section = raw_cfg.get(section_key)
        if not isinstance(section, Mapping):
            continue
        for tls_id, info in section.items():
            if not isinstance(info, Mapping):
                continue
            approaches = info.get("approaches")
            if isinstance(approaches, Mapping):
                counts: dict[str, int] = {}
                for ap, lanes in approaches.items():
                    if isinstance(lanes, (list, tuple, set)) and len(lanes) > 0:
                        counts[str(ap).upper()] = len(lanes)
                if counts:
                    result[str(tls_id)] = counts
    return result


def load_config(
    env: Mapping[str, str] | None = None,
    config_path: str | Path | None = None,
) -> DecisionConfig:
    """Load DecisionConfig with precedence: ENV > config.yaml > defaults."""
    environ = os.environ if env is None else env

    resolved_path: Path | None = None
    if config_path is not None:
        resolved_path = Path(config_path)
    elif environ.get("CONFIG_PATH"):
        resolved_path = Path(environ["CONFIG_PATH"])
    elif environ.get("NETWORK_DIR"):
        resolved_path = Path(environ["NETWORK_DIR"]) / "config.yaml"

    yaml_data: dict[str, Any] = {}
    if resolved_path is not None and resolved_path.is_file():
        if yaml is None:
            logger.warning(
                "PyYAML not installed; skipping config file %s", resolved_path
            )
        else:
            with resolved_path.open("r", encoding="utf-8") as fh:
                loaded = yaml.safe_load(fh)
                if isinstance(loaded, dict):
                    yaml_data = loaded
            logger.info("Loaded network config from %s", resolved_path)
    elif resolved_path is not None:
        logger.warning(
            "Config file %s not found; using ENV and built-in defaults", resolved_path
        )

    thresholds = yaml_data.get("thresholds", {})
    if not isinstance(thresholds, Mapping):
        thresholds = {}
    decision_sec = yaml_data.get("decision", {})
    if not isinstance(decision_sec, Mapping):
        decision_sec = {}

    def _pick(env_key: str, yaml_keys: tuple[str, ...], default: Any) -> Any:
        if env_key in environ and environ[env_key] != "":
            return environ[env_key]
        for container in (decision_sec, thresholds, yaml_data):
            for key in yaml_keys:
                if key in container and container[key] is not None:
                    return container[key]
        return default

    raw_group_id = environ.get("KAFKA_GROUP_ID", "").strip()
    if raw_group_id:
        kafka_group_id = raw_group_id
    else:
        base_group = str(_pick("KAFKA_GROUP_ID", ("kafka_group_id",), "decision-service"))
        run_id_env = environ.get("RUN_ID", "").strip()
        if run_id_env:
            safe_run = "".join(c if (c.isalnum() or c in "-_.") else "_" for c in run_id_env)
            kafka_group_id = f"{base_group}-{safe_run}"
        else:
            kafka_group_id = base_group

    return DecisionConfig(
        control_mode=str(_pick("CONTROL_MODE", ("control_mode",), "adaptive")).strip().lower(),
        kafka_bootstrap=str(_pick("KAFKA_BOOTSTRAP", ("kafka_bootstrap",), "kafka:9092")),
        kafka_group_id=kafka_group_id,
        topic_metrics=str(_pick("TOPIC_METRICS", ("topic_metrics",), "traffic.metrics")),
        topic_control=str(_pick("TOPIC_CONTROL", ("topic_control",), "traffic.control")),
        topic_events=str(_pick("TOPIC_EVENTS", ("topic_events",), "traffic.events")),
        q_low=float(_pick("Q_LOW", ("q_low", "low_queue_max", "Q_LOW"), 8.0)),
        wait_low=float(_pick("WAIT_LOW", ("wait_low", "low_wait_max", "WAIT_LOW"), 30.0)),
        q_high=float(_pick("Q_HIGH", ("q_high", "Q_HIGH"), 20.0)),
        q_high_exit=float(_pick("Q_HIGH_EXIT", ("q_high_exit", "Q_HIGH_EXIT"), 14.0)),
        wait_high=float(_pick("WAIT_HIGH", ("wait_high", "WAIT_HIGH"), 60.0)),
        wait_high_exit=float(_pick("WAIT_HIGH_EXIT", ("wait_high_exit", "WAIT_HIGH_EXIT"), 40.0)),
        n_consec=int(_pick("N_CONSEC", ("n_consec", "N_CONSEC"), 3)),
        min_hold_sec=float(_pick("MIN_HOLD_SEC", ("min_hold_sec", "MIN_HOLD_SEC"), 60.0)),
        smoothing_windows=int(_pick("SMOOTHING_WINDOWS", ("smoothing_windows",), 1)),
        direction_ratio=float(_pick("DIRECTION_RATIO", ("direction_ratio",), 1.0)),
        flip_q_high=float(_pick("FLIP_Q_HIGH", ("flip_q_high",), 0.0)),
        flip_ratio=float(_pick("FLIP_RATIO", ("flip_ratio",), 1.0)),
        window_sec=float(_pick("WINDOW_SEC", ("window_sec", "WINDOW_SEC"), 10.0)),
        window_flush_timeout_sec=float(
            _pick("WINDOW_FLUSH_TIMEOUT_SEC", ("window_flush_timeout_sec",), 2.5)
        ),
        queue_metric_field=str(
            _pick("QUEUE_METRIC_FIELD", ("queue_metric_field",), "queue_avg")
        ),
        expected_approaches=_extract_expected_approaches(yaml_data),
        approach_lane_counts=_extract_approach_lane_counts(yaml_data),
    )


# ---------------------------------------------------------------------------
# Parsing & Data Models
# ---------------------------------------------------------------------------


def parse_timestamp_to_epoch_sec(value: Any) -> float:
    """Parse ISO-8601 string, epoch ms, or epoch s into float epoch seconds."""
    if isinstance(value, (int, float)):
        numeric = float(value)
        # Values above 1e11 are epoch milliseconds (valid through year 5138)
        return numeric / 1000.0 if abs(numeric) > 1e11 else numeric
    if isinstance(value, str):
        text = value.strip()
        try:
            numeric = float(text)
            return numeric / 1000.0 if abs(numeric) > 1e11 else numeric
        except ValueError:
            pass
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    raise ValueError(f"Unsupported timestamp value: {value!r}")


@dataclass(frozen=True)
class ApproachMetric:
    """Single message from `traffic.metrics` (window x tls_id x approach)."""

    run_id: str
    tls_id: str
    approach: str  # "N" | "S" | "E" | "W"
    window_start: float
    window_end: float
    sim_time_end: float
    queue_avg: float
    queue_max: float
    wait_avg: float
    speed_avg: float
    occ_avg: float
    veh_avg: float
    n_records: int
    last_ts_wall: float
    emitted_at: float


def parse_metric_message(payload: Mapping[str, Any]) -> ApproachMetric:
    """Validate and normalize a decoded JSON dict from `traffic.metrics`."""
    approach = str(payload["approach"]).strip().upper()
    if approach not in DEFAULT_APPROACHES:
        raise ValueError(f"Invalid approach {approach!r}; expected one of N/S/E/W")

    window_start = parse_timestamp_to_epoch_sec(payload["window_start"])
    window_end = parse_timestamp_to_epoch_sec(payload["window_end"])
    last_ts_wall = parse_timestamp_to_epoch_sec(payload["last_ts_wall"])
    emitted_at_raw = payload.get("emitted_at", payload["last_ts_wall"])
    emitted_at = parse_timestamp_to_epoch_sec(emitted_at_raw)

    return ApproachMetric(
        run_id=str(payload["run_id"]),
        tls_id=str(payload["tls_id"]),
        approach=approach,
        window_start=window_start,
        window_end=window_end,
        sim_time_end=float(payload["sim_time_end"]),
        queue_avg=float(payload.get("queue_avg", 0.0)),
        queue_max=float(payload.get("queue_max", 0.0)),
        wait_avg=float(payload.get("wait_avg", 0.0)),
        speed_avg=float(payload.get("speed_avg", 0.0)),
        occ_avg=float(payload.get("occ_avg", 0.0)),
        veh_avg=float(payload.get("veh_avg", 0.0)),
        n_records=int(payload.get("n_records", 0)),
        last_ts_wall=last_ts_wall,
        emitted_at=emitted_at,
    )


@dataclass(frozen=True)
class AggregatedWindow:
    """Combined N/S/E/W metrics for one `(run_id, tls_id, window)`."""

    run_id: str
    tls_id: str
    window_start: float
    window_end: float
    sim_time: float
    queue_ns: float
    queue_ew: float
    wait_ns: float
    wait_ew: float
    wait: float
    window_last_ts: float
    emitted_at: float
    approaches_present: frozenset[str]


# ---------------------------------------------------------------------------
# Window Aggregator (Kafka-independent)
# ---------------------------------------------------------------------------


@dataclass
class _WindowBucket:
    run_id: str
    tls_id: str
    window_start: float
    window_end: float
    first_seen_wall: float
    approaches: dict[str, ApproachMetric] = field(default_factory=dict)


class WindowAggregator:
    """Buffers per-approach Spark metrics and emits complete intersection windows.

    Window completion rules (any triggers flush):
      1. All expected approaches for `tls_id` (default N, S, E, W) have arrived.
      2. A strictly newer `window_end` arrives for the same `(run_id, tls_id)`,
         which flushes all older open windows in chronological order.
      3. Wall-clock timeout (`window_flush_timeout_sec`) elapses since the first
         approach of that window arrived (checked via `flush_expired()`).
    """

    def __init__(
        self,
        config: DecisionConfig,
        wall_clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config
        self._wall_clock = wall_clock
        # (run_id, tls_id) -> {window_end: _WindowBucket}
        self._buckets: dict[tuple[str, str], dict[float, _WindowBucket]] = {}
        # (run_id, tls_id) -> highest flushed window_end (guards against late duplicates)
        self._last_flushed: dict[tuple[str, str], float] = {}

    def add(self, metric: ApproachMetric) -> list[AggregatedWindow]:
        """Ingest one approach metric and return any newly completed windows."""
        key = (metric.run_id, metric.tls_id)
        last_flushed = self._last_flushed.get(key)
        if last_flushed is not None and metric.window_end <= last_flushed:
            logger.debug(
                "Ignoring late/duplicate metric for %s window_end=%s (last_flushed=%s)",
                key,
                metric.window_end,
                last_flushed,
            )
            return []

        ready: list[AggregatedWindow] = []
        tls_buckets = self._buckets.setdefault(key, {})

        # Rule 2: strictly newer window_end flushes all older open windows in order
        older_ends = sorted(w_end for w_end in tls_buckets if w_end < metric.window_end)
        for old_end in older_ends:
            bucket = tls_buckets.pop(old_end)
            ready.append(self._finalize_bucket(bucket))
            self._last_flushed[key] = max(self._last_flushed.get(key, -1.0), old_end)

        # Insert into current bucket
        bucket = tls_buckets.get(metric.window_end)
        if bucket is None:
            bucket = _WindowBucket(
                run_id=metric.run_id,
                tls_id=metric.tls_id,
                window_start=metric.window_start,
                window_end=metric.window_end,
                first_seen_wall=self._wall_clock(),
            )
            tls_buckets[metric.window_end] = bucket
        bucket.approaches[metric.approach] = metric

        # Rule 1: all expected approaches received
        expected = self._config.approaches_for(metric.tls_id)
        if expected.issubset(bucket.approaches.keys()):
            tls_buckets.pop(metric.window_end)
            ready.append(self._finalize_bucket(bucket))
            self._last_flushed[key] = max(
                self._last_flushed.get(key, -1.0), metric.window_end
            )

        if not tls_buckets:
            self._buckets.pop(key, None)

        return ready

    def flush_expired(self, now_wall: float | None = None) -> list[AggregatedWindow]:
        """Rule 3: flush any open windows whose wall-clock age exceeds timeout."""
        now = self._wall_clock() if now_wall is None else now_wall
        timeout = self._config.window_flush_timeout_sec
        ready: list[AggregatedWindow] = []

        for key in list(self._buckets.keys()):
            tls_buckets = self._buckets[key]
            expired_ends = sorted(
                w_end
                for w_end, b in tls_buckets.items()
                if (now - b.first_seen_wall) >= timeout
            )
            for w_end in expired_ends:
                bucket = tls_buckets.pop(w_end)
                ready.append(self._finalize_bucket(bucket))
                self._last_flushed[key] = max(
                    self._last_flushed.get(key, -1.0), w_end
                )
            if not tls_buckets:
                self._buckets.pop(key, None)

        return ready

    def flush_all(self) -> list[AggregatedWindow]:
        """Force-flush all buffered windows (used on graceful shutdown)."""
        ready: list[AggregatedWindow] = []
        for key in list(self._buckets.keys()):
            tls_buckets = self._buckets.pop(key)
            for w_end in sorted(tls_buckets.keys()):
                bucket = tls_buckets[w_end]
                ready.append(self._finalize_bucket(bucket))
                self._last_flushed[key] = max(
                    self._last_flushed.get(key, -1.0), w_end
                )
        return ready

    def _finalize_bucket(self, bucket: _WindowBucket) -> AggregatedWindow:
        q_field = self._config.queue_metric_field
        queue_ns = sum(
            getattr(m, q_field) * self._config.lane_count_for(bucket.tls_id, ap)
            for ap, m in bucket.approaches.items()
            if ap in NS_APPROACHES
        )
        queue_ew = sum(
            getattr(m, q_field) * self._config.lane_count_for(bucket.tls_id, ap)
            for ap, m in bucket.approaches.items()
            if ap in EW_APPROACHES
        )
        ns_waits = [
            m.wait_avg for ap, m in bucket.approaches.items() if ap in NS_APPROACHES
        ]
        ew_waits = [
            m.wait_avg for ap, m in bucket.approaches.items() if ap in EW_APPROACHES
        ]
        wait_ns = max(ns_waits) if ns_waits else 0.0
        wait_ew = max(ew_waits) if ew_waits else 0.0
        wait = max(wait_ns, wait_ew)

        sim_time = max(m.sim_time_end for m in bucket.approaches.values())
        window_last_ts = max(m.last_ts_wall for m in bucket.approaches.values())
        emitted_at = max(m.emitted_at for m in bucket.approaches.values())

        return AggregatedWindow(
            run_id=bucket.run_id,
            tls_id=bucket.tls_id,
            window_start=bucket.window_start,
            window_end=bucket.window_end,
            sim_time=sim_time,
            queue_ns=queue_ns,
            queue_ew=queue_ew,
            wait_ns=wait_ns,
            wait_ew=wait_ew,
            wait=wait,
            window_last_ts=window_last_ts,
            emitted_at=emitted_at,
            approaches_present=frozenset(bucket.approaches.keys()),
        )


# ---------------------------------------------------------------------------
# Pure Decision Engine (Kafka-independent)
# ---------------------------------------------------------------------------


@dataclass
class IntersectionState:
    """Mutable per-(run_id, tls_id) state for hysteresis, smoothing & hold tracking."""

    program: str = "normal"
    level: str = "LOW"  # "LOW" | "MEDIUM" | "HIGH"
    high_count: int = 0
    last_change_sim_time: float | None = None
    hist_q_ns: deque[float] = field(default_factory=deque)
    hist_q_ew: deque[float] = field(default_factory=deque)
    hist_w_ns: deque[float] = field(default_factory=deque)
    hist_w_ew: deque[float] = field(default_factory=deque)


@dataclass(frozen=True)
class DecisionOutput:
    """Emitted message ready for Kafka publishing."""

    topic: str
    key: str
    payload: dict[str, Any]


class DecisionEngine:
    """Rule-based adaptive signal controller (no ML/RL).

    State is isolated by `(run_id, tls_id)`: a new `run_id` automatically
    starts with a fresh state (`program="normal"`, `level="LOW"`,
    `high_count=0`, `last_change_sim_time=None`).
    """

    def __init__(
        self,
        config: DecisionConfig,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._config = config
        self._clock = clock
        self._states: dict[tuple[str, str], IntersectionState] = {}
        self._run_order: list[str] = []

    def get_state(self, run_id: str, tls_id: str) -> IntersectionState:
        """Return (or initialize) state for `(run_id, tls_id)`."""
        key = (run_id, tls_id)
        if key not in self._states:
            if run_id not in self._run_order:
                self._run_order.append(run_id)
                self._evict_old_runs()
            self._states[key] = IntersectionState()
        return self._states[key]

    def _evict_old_runs(self) -> None:
        while len(self._run_order) > self._config.max_tracked_runs:
            oldest_run = self._run_order.pop(0)
            for k in [k for k in self._states if k[0] == oldest_run]:
                del self._states[k]

    def evaluate(self, window: AggregatedWindow) -> DecisionOutput | None:
        """Evaluate one aggregated intersection window and return a command/event if plan changes."""
        cfg = self._config
        s = self.get_state(window.run_id, window.tls_id)

        # Optional cycle-scale rolling smoothing (smoothing_windows=1 -> raw single window)
        sw = cfg.smoothing_windows
        if sw > 1:
            s.hist_q_ns.append(window.queue_ns)
            s.hist_q_ew.append(window.queue_ew)
            s.hist_w_ns.append(window.wait_ns)
            s.hist_w_ew.append(window.wait_ew)
            while len(s.hist_q_ns) > sw:
                s.hist_q_ns.popleft()
                s.hist_q_ew.popleft()
                s.hist_w_ns.popleft()
                s.hist_w_ew.popleft()
            eff_q_ns = sum(s.hist_q_ns) / len(s.hist_q_ns)
            eff_q_ew = sum(s.hist_q_ew) / len(s.hist_q_ew)
            eff_w_ns = sum(s.hist_w_ns) / len(s.hist_w_ns)
            eff_w_ew = sum(s.hist_w_ew) / len(s.hist_w_ew)
        else:
            eff_q_ns = window.queue_ns
            eff_q_ew = window.queue_ew
            eff_w_ns = window.wait_ns
            eff_w_ew = window.wait_ew

        q = max(eff_q_ns, eff_q_ew)
        w = max(eff_w_ns, eff_w_ew)

        is_high_enter = (q >= cfg.q_high) or (w >= cfg.wait_high)
        is_high_exit = (q <= cfg.q_high_exit) and (w <= cfg.wait_high_exit)
        is_low = (q < cfg.q_low) and (w < cfg.wait_low)

        # 1. Update congestion level with consecutive windows + hysteresis
        transition_tag = "steady"
        if s.level != "HIGH":
            if is_high_enter:
                s.high_count += 1
                if s.high_count >= cfg.n_consec:
                    s.level = "HIGH"
                    transition_tag = f"high_consec={s.high_count}"
                else:
                    # Elevated load observed, waiting for N_CONSEC confirmation
                    s.level = "MEDIUM"
            else:
                s.high_count = 0
                s.level = "LOW" if is_low else "MEDIUM"
        else:
            # Currently HIGH: remain HIGH until BOTH queue and wait drop below exit thresholds
            if is_high_exit:
                s.high_count = 0
                s.level = "LOW" if is_low else "MEDIUM"
                transition_tag = "hysteresis_exit"
            else:
                transition_tag = "high_hold"

        # 2. Choose target signal program
        if s.level == "HIGH":
            if s.program in {"ns_prio", "ew_prio"} and (
                cfg.flip_q_high > 0.0 or cfg.flip_ratio > 1.0
            ):
                # Already in a priority plan: only flip directly to the opposing priority
                # when the opposing axis is genuinely overloaded (prevents phase-chasing).
                opp_q = eff_q_ns if s.program == "ew_prio" else eff_q_ew
                cur_q = eff_q_ew if s.program == "ew_prio" else eff_q_ns
                if opp_q >= cfg.flip_q_high and opp_q > cur_q * cfg.flip_ratio:
                    target = "ns_prio" if s.program == "ew_prio" else "ew_prio"
                else:
                    target = s.program
            elif cfg.direction_ratio > 1.0 and s.program == "normal":
                if eff_q_ew > eff_q_ns * cfg.direction_ratio:
                    target = "ew_prio"
                elif eff_q_ns > eff_q_ew * cfg.direction_ratio:
                    target = "ns_prio"
                else:
                    # Balanced congestion -> stay on normal rather than starving one axis
                    target = "normal"
            else:
                if eff_q_ns > eff_q_ew:
                    target = "ns_prio"
                elif eff_q_ew > eff_q_ns:
                    target = "ew_prio"
                elif eff_w_ns > eff_w_ew:
                    target = "ns_prio"
                elif eff_w_ew > eff_w_ns:
                    target = "ew_prio"
                elif s.program in {"ns_prio", "ew_prio"}:
                    # Tie-breaker: keep existing priority to avoid unnecessary flapping
                    target = s.program
                else:
                    target = "ns_prio"
        elif s.level == "LOW":
            target = "normal"
        else:
            # MEDIUM: keep the current plan; return to normal only once the load is LOW.
            # This prevents dropping a priority plan while the queue is still building up.
            target = s.program

        # 3. Check plan change & minimum hold time (simulation seconds)
        if target == s.program:
            return None

        if (
            s.last_change_sim_time is not None
            and (window.sim_time - s.last_change_sim_time) < cfg.min_hold_sec
        ):
            logger.debug(
                "[%s/%s] Holding program=%s (target=%s blocked by MIN_HOLD_SEC: %.1fs < %.1fs)",
                window.run_id,
                window.tls_id,
                s.program,
                target,
                window.sim_time - s.last_change_sim_time,
                cfg.min_hold_sec,
            )
            return None

        old_program = s.program
        s.program = target
        s.last_change_sim_time = window.sim_time
        decided_at = self._clock()

        reason = (
            f"{transition_tag}; level={s.level}; "
            f"q_ns={eff_q_ns:.2f}; q_ew={eff_q_ew:.2f}; "
            f"wait={w:.2f}"
        )

        # 4. Build Kafka output according to CONTROL_MODE and SOZLESME.md
        if cfg.control_mode == "adaptive":
            payload: dict[str, Any] = {
                "run_id": window.run_id,
                "tls_id": window.tls_id,
                "old_program": old_program,
                "new_program": target,
                "level": s.level,
                "reason": reason,
                "window_last_ts": window.window_last_ts,
                "emitted_at": window.emitted_at,
                "decided_at": decided_at,
                "sim_time": window.sim_time,
                "applied": False,
            }
            return DecisionOutput(
                topic=cfg.topic_control,
                key=window.tls_id,
                payload=payload,
            )

        # CONTROL_MODE == "fixed": do NOT send to traffic.control;
        # log counterfactual decision directly to traffic.events with applied=False
        event_payload: dict[str, Any] = {
            "run_id": window.run_id,
            "tls_id": window.tls_id,
            "old_program": old_program,
            "new_program": target,
            "reason": reason,
            "window_last_ts": window.window_last_ts,
            "emitted_at": window.emitted_at,
            "decided_at": decided_at,
            "applied_at": 0.0,
            "sim_time": window.sim_time,
            "mode": "fixed",
            "applied": False,
        }
        return DecisionOutput(
            topic=cfg.topic_events,
            key=window.tls_id,
            payload=event_payload,
        )


# ---------------------------------------------------------------------------
# Kafka Runtime Wrapper
# ---------------------------------------------------------------------------


class DecisionServiceRunner:
    """Connects `WindowAggregator` and `DecisionEngine` to Kafka topics."""

    def __init__(self, config: DecisionConfig) -> None:
        from confluent_kafka import Consumer, Producer  # type: ignore[import-not-found]

        self._config = config
        self._aggregator = WindowAggregator(config)
        self._engine = DecisionEngine(config)
        self._running = True

        self._consumer = Consumer(
            {
                "bootstrap.servers": config.kafka_bootstrap,
                "group.id": config.kafka_group_id,
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
            }
        )
        self._producer = Producer(
            {
                "bootstrap.servers": config.kafka_bootstrap,
                "linger.ms": 5,
            }
        )
        self._consumed_count = 0

    def stop(self) -> None:
        self._running = False

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            logger.error("Kafka delivery failed: %s", err)
        else:
            logger.debug(
                "Delivered to %s[%s]@%s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def _emit(self, output: DecisionOutput) -> None:
        self._producer.produce(
            topic=output.topic,
            key=output.key.encode("utf-8"),
            value=json.dumps(output.payload).encode("utf-8"),
            on_delivery=self._on_delivery,
        )
        self._producer.poll(0)
        logger.info(
            "Decision emitted -> topic=%s run_id=%s tls=%s %s->%s sim_t=%.1f reason=%s",
            output.topic,
            output.payload["run_id"],
            output.key,
            output.payload["old_program"],
            output.payload["new_program"],
            output.payload["sim_time"],
            output.payload["reason"],
        )

    def _process_windows(self, windows: list[AggregatedWindow]) -> None:
        for window in windows:
            decision = self._engine.evaluate(window)
            if decision is not None:
                self._emit(decision)

    def _on_assign(self, consumer: Any, partitions: list[Any]) -> None:
        parts_str = ", ".join(f"{p.topic}[{p.partition}]@{p.offset}" for p in partitions)
        logger.info("Kafka partitions assigned (group=%s): %s", self._config.kafka_group_id, parts_str)

    def _on_revoke(self, consumer: Any, partitions: list[Any]) -> None:
        parts_str = ", ".join(f"{p.topic}[{p.partition}]" for p in partitions)
        logger.info("Kafka partitions revoked (group=%s): %s", self._config.kafka_group_id, parts_str)

    def run(self) -> None:
        self._consumer.subscribe(
            [self._config.topic_metrics],
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
        )
        cfg = self._config
        logger.info(
            "Decision service started (mode=%s, group=%s, bootstrap=%s, metrics=%s, control=%s, events=%s)",
            cfg.control_mode,
            cfg.kafka_group_id,
            cfg.kafka_bootstrap,
            cfg.topic_metrics,
            cfg.topic_control,
            cfg.topic_events,
        )
        logger.info(
            "Effective thresholds: q_high=%.2f q_high_exit=%.2f q_low=%.2f "
            "wait_high=%.1f wait_high_exit=%.1f wait_low=%.1f "
            "n_consec=%d min_hold=%.1fs smooth=%d dir_ratio=%.2f flip_q=%.2f flip_ratio=%.2f lane_weights=%s",
            cfg.q_high,
            cfg.q_high_exit,
            cfg.q_low,
            cfg.wait_high,
            cfg.wait_high_exit,
            cfg.wait_low,
            cfg.n_consec,
            cfg.min_hold_sec,
            cfg.smoothing_windows,
            cfg.direction_ratio,
            cfg.flip_q_high,
            cfg.flip_ratio,
            bool(cfg.approach_lane_counts),
        )
        try:
            while self._running:
                msg = self._consumer.poll(timeout=0.25)
                if msg is None:
                    self._process_windows(self._aggregator.flush_expired())
                    self._producer.poll(0)
                    continue

                if msg.error():
                    logger.error("Kafka consumer error: %s", msg.error())
                    continue

                try:
                    raw_value = msg.value().decode("utf-8")
                    payload = json.loads(raw_value)
                    metric = parse_metric_message(payload)
                except Exception as exc:
                    logger.warning("Skipping malformed metrics message: %s", exc)
                    continue

                self._consumed_count += 1
                if self._consumed_count == 1:
                    logger.info(
                        "First metric received: run_id=%s tls=%s ap=%s sim_t=%.1f",
                        metric.run_id,
                        metric.tls_id,
                        metric.approach,
                        metric.sim_time_end,
                    )

                ready_windows = self._aggregator.add(metric)
                self._process_windows(ready_windows)
                self._process_windows(self._aggregator.flush_expired())
        finally:
            self._process_windows(self._aggregator.flush_all())
            self._producer.flush(timeout=5.0)
            self._consumer.close()
            logger.info("Decision service stopped cleanly (consumed=%d).", self._consumed_count)


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        stream=sys.stdout,
    )
    config = load_config()
    runner = DecisionServiceRunner(config)

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s; shutting down...", signum)
        runner.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    runner.run()


if __name__ == "__main__":
    main()
