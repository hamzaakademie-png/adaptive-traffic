"""Unit tests for services.sumo_bridge.bridge (runs without Kafka or SUMO)."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from services.sumo_bridge.bridge import (
    BridgeConfig,
    SumoBridge,
    build_sumo_cmd,
    compute_approach_from_shape,
    load_config,
    parse_network_config,
    resolve_lane_approaches,
    wait_for_kafka,
)


# ---------------------------------------------------------------------------
# Lightweight mocks for confluent-kafka and TraCI / sumolib
# ---------------------------------------------------------------------------


class FakeKafkaMessage:
    def __init__(self, value: dict[str, Any] | bytes | None, err: Any = None) -> None:
        if isinstance(value, dict):
            self._value: bytes | None = json.dumps(value).encode("utf-8")
        else:
            self._value = value
        self._err = err

    def value(self) -> bytes | None:
        return self._value

    def error(self) -> Any:
        return self._err


class FakeProducer:
    def __init__(self, fail_list_topics: int = 0, raise_buffer_error_once: bool = False) -> None:
        self.produced: list[dict[str, Any]] = []
        self.poll_calls: int = 0
        self.flush_calls: int = 0
        self.list_topics_calls: int = 0
        self._fail_list_topics = fail_list_topics
        self._raise_buffer_error_once = raise_buffer_error_once

    def list_topics(self, timeout: float = 5.0) -> Any:
        self.list_topics_calls += 1
        if self.list_topics_calls <= self._fail_list_topics:
            raise RuntimeError("broker not available")
        return SimpleNamespace(brokers={1: "kafka:9092"})

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any = None) -> None:
        if self._raise_buffer_error_once:
            self._raise_buffer_error_once = False
            raise BufferError("Local: Queue full")
        self.produced.append(
            {
                "topic": topic,
                "key": key.decode("utf-8"),
                "value": json.loads(value.decode("utf-8")),
            }
        )
        if on_delivery is not None:
            on_delivery(None, SimpleNamespace(topic=lambda: topic))

    def poll(self, timeout: float = 0.0) -> int:
        self.poll_calls += 1
        return 0

    def flush(self, timeout: float = 10.0) -> int:
        self.flush_calls += 1
        return 0


class FakeConsumer:
    def __init__(self, step_messages: dict[int, list[FakeKafkaMessage]] | None = None) -> None:
        self.subscribed: list[str] = []
        self.closed: bool = False
        self._step_messages = step_messages or {}
        self._queue: list[FakeKafkaMessage] = []

    def push_for_step(self, step: int) -> None:
        if step in self._step_messages:
            self._queue.extend(self._step_messages[step])

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed.extend(topics)

    def poll(self, timeout: float = 0.0) -> FakeKafkaMessage | None:
        if self._queue:
            return self._queue.pop(0)
        return None

    def close(self) -> None:
        self.closed = True


class FakeTraci:
    def __init__(
        self,
        tls_lanes: dict[str, list[str]],
        total_steps: int = 3,
        consumer: FakeConsumer | None = None,
        fail_on_step: int | None = None,
    ) -> None:
        self.tls_lanes = tls_lanes
        self.total_steps = total_steps
        self.current_step = 0
        self.started_cmd: list[str] | None = None
        self.closed = False
        self.program_calls: list[tuple[str, str]] = []
        self._consumer = consumer
        self._fail_on_step = fail_on_step

        self.simulation = SimpleNamespace(
            getMinExpectedNumber=self._get_min_expected,
            getTime=self._get_time,
        )
        self.trafficlight = SimpleNamespace(
            getIDList=lambda: list(self.tls_lanes.keys()),
            getControlledLanes=lambda tls_id: list(self.tls_lanes[tls_id]),
            setProgram=self._set_program,
        )
        self.lane = SimpleNamespace(
            getLastStepHaltingNumber=lambda lane: 4 if lane.startswith("N") else 1,
            getLastStepMeanSpeed=lambda lane: 6.5,
            getLastStepOccupancy=lambda lane: 22.5,
            getWaitingTime=lambda lane: 18.0,
            getLastStepVehicleNumber=lambda lane: 7,
        )

    def start(self, cmd: list[str]) -> None:
        self.started_cmd = list(cmd)

    def simulationStep(self) -> None:
        self.current_step += 1
        if self._fail_on_step is not None and self.current_step == self._fail_on_step:
            raise RuntimeError("Simulated TraCI crash")
        if self._consumer is not None:
            self._consumer.push_for_step(self.current_step)

    def _get_min_expected(self) -> int:
        return 1 if self.current_step < self.total_steps else 0

    def _get_time(self) -> float:
        return float(self.current_step)

    def _set_program(self, tls_id: str, program_id: str) -> None:
        self.program_calls.append((tls_id, program_id))

    def close(self) -> None:
        self.closed = True


class FakeSumolib:
    def __init__(self, lane_shapes: dict[str, list[tuple[float, float]]]) -> None:
        self._shapes = lane_shapes
        self.net = SimpleNamespace(readNet=self._read_net)

    def _read_net(self, _path: str) -> Any:
        shapes = self._shapes

        class _Net:
            def getLane(self, lane_id: str) -> Any:
                if lane_id not in shapes:
                    return None
                return SimpleNamespace(getShape=lambda: shapes[lane_id])

        return _Net()


# ---------------------------------------------------------------------------
# Configuration & Geometry Tests
# ---------------------------------------------------------------------------


def test_load_config_generates_run_id_and_reads_yaml(tmp_path: Path) -> None:
    net_dir = tmp_path / "networks" / "izmit"
    net_dir.mkdir(parents=True)
    (net_dir / "s1_surge.sumocfg").write_text("<configuration/>", encoding="utf-8")
    (net_dir / "config.yaml").write_text(
        yaml.safe_dump(
            {
                "tls_ids": ["J1", "J2", "J3"],
                "approaches": {
                    "J1": {"N": ["N_in_0"], "S": ["S_in_0"]},
                    "J2": {"E_in_0": "E", "W_in_0": "W"},
                },
            }
        ),
        encoding="utf-8",
    )

    cfg = load_config(
        environ={
            "NETWORK_DIR": str(net_dir),
            "SCENARIO": "s1_surge",
            "SEED": "2",
            "CONTROL_MODE": "adaptive",
            "SIM_SPEED": "5",
            "SIM_END": "3600",
            "RESULTS_DIR": str(tmp_path / "results"),
        }
    )

    assert cfg.run_id == "s1_surge_adaptive_seed2"
    assert cfg.tls_ids == ["J1", "J2", "J3"]
    assert cfg.lane_approaches == {
        "N_in_0": "N",
        "S_in_0": "S",
        "E_in_0": "E",
        "W_in_0": "W",
    }
    assert cfg.results_dir == tmp_path / "results" / "s1_surge_adaptive_seed2"
    assert cfg.sumocfg_file == net_dir / "s1_surge.sumocfg"


def test_load_config_respects_explicit_run_id_and_rejects_bad_mode(tmp_path: Path) -> None:
    cfg = load_config(
        environ={
            "NETWORK_DIR": str(tmp_path / "missing"),
            "RUN_ID": "custom_run_42",
            "CONTROL_MODE": "fixed",
        }
    )
    assert cfg.run_id == "custom_run_42"
    assert cfg.control_mode == "fixed"

    with pytest.raises(ValueError, match="Invalid CONTROL_MODE"):
        load_config(environ={"CONTROL_MODE": "rl_agent"})


def test_parse_network_config_supports_intersections_list() -> None:
    tls_ids, approaches, _ = parse_network_config(
        {
            "intersections": [
                {"id": "J1", "approaches": {"lane_a": "n", "lane_b": "s"}},
                {"id": "J2", "lanes": {"E": ["lane_c"], "W": ["lane_d"]}},
            ]
        }
    )
    assert tls_ids == ["J1", "J2"]
    assert approaches == {"lane_a": "N", "lane_b": "S", "lane_c": "E", "lane_d": "W"}


def test_compute_approach_from_shape_all_directions() -> None:
    # Travelling South (dy < 0) -> North approach
    assert compute_approach_from_shape([(0.0, 100.0), (0.0, 0.0)]) == "N"
    # Travelling North (dy > 0) -> South approach
    assert compute_approach_from_shape([(0.0, 0.0), (0.0, 100.0)]) == "S"
    # Travelling West (dx < 0) -> East approach
    assert compute_approach_from_shape([(100.0, 0.0), (0.0, 0.0)]) == "E"
    # Travelling East (dx > 0) -> West approach
    assert compute_approach_from_shape([(0.0, 0.0), (100.0, 0.0)]) == "W"
    # Curved lane: last segment determines approach
    assert compute_approach_from_shape([(0.0, 0.0), (50.0, 0.0), (50.0, 80.0)]) == "S"
    # Degenerate shape
    assert compute_approach_from_shape([(1.0, 1.0)]) == "UNKNOWN"


def test_resolve_lane_approaches_prefers_config_then_sumolib(tmp_path: Path) -> None:
    net_file = tmp_path / "net.net.xml"
    net_file.write_text("<net/>", encoding="utf-8")

    fake_sumolib = FakeSumolib(
        {
            "auto_north": [(0.0, 50.0), (0.0, 0.0)],
            "auto_west": [(0.0, 0.0), (40.0, 0.0)],
            "override_lane": [(0.0, 0.0), (40.0, 0.0)],
        }
    )

    resolved = resolve_lane_approaches(
        lanes=["override_lane", "auto_north", "auto_west", "missing_lane"],
        config_map={"override_lane": "E"},
        net_file=net_file,
        sumolib_mod=fake_sumolib,
    )
    assert resolved == {
        "override_lane": "E",
        "auto_north": "N",
        "auto_west": "W",
        "missing_lane": "UNKNOWN",
    }


def test_build_sumo_cmd_contains_seed_and_xml_outputs(tmp_path: Path) -> None:
    cfg = BridgeConfig(
        network_dir=tmp_path / "networks" / "izmit",
        scenario="s0_normal",
        seed=3,
        control_mode="adaptive",
        sim_speed=5.0,
        sim_end=3600.0,
        kafka_bootstrap="kafka:9092",
        topic_raw="traffic.raw",
        topic_control="traffic.control",
        topic_events="traffic.events",
        run_id="s0_normal_adaptive_seed3",
        results_dir=tmp_path / "results" / "s0_normal_adaptive_seed3",
        sumocfg_file=tmp_path / "networks" / "izmit" / "s0_normal.sumocfg",
    )
    cmd = build_sumo_cmd(cfg)

    assert cmd[0] == "sumo"
    assert "--seed" in cmd and cmd[cmd.index("--seed") + 1] == "3"
    assert "--tripinfo-output" in cmd
    assert cmd[cmd.index("--tripinfo-output") + 1].endswith("tripinfo.xml")
    assert "--summary-output" in cmd
    assert cmd[cmd.index("--summary-output") + 1].endswith("summary.xml")
    assert "--queue-output" in cmd
    assert cmd[cmd.index("--queue-output") + 1].endswith("queue.xml")


# ---------------------------------------------------------------------------
# Kafka Readiness Retry Tests
# ---------------------------------------------------------------------------


def test_wait_for_kafka_retries_until_ready() -> None:
    producer = FakeProducer(fail_list_topics=2)
    clock = [0.0]
    sleeps: list[float] = []

    def fake_mono() -> float:
        return clock[0]

    def fake_sleep(dt: float) -> None:
        sleeps.append(dt)
        clock[0] += dt

    wait_for_kafka(
        client=producer,
        timeout_sec=30.0,
        retry_interval_sec=2.0,
        monotonic_fn=fake_mono,
        sleep_fn=fake_sleep,
    )
    assert producer.list_topics_calls == 3
    assert sleeps == [2.0, 2.0]


def test_wait_for_kafka_times_out() -> None:
    producer = FakeProducer(fail_list_topics=999)
    clock = [0.0]

    def fake_mono() -> float:
        return clock[0]

    def fake_sleep(dt: float) -> None:
        clock[0] += dt

    with pytest.raises(TimeoutError):
        wait_for_kafka(
            client=producer,
            timeout_sec=5.0,
            retry_interval_sec=2.0,
            monotonic_fn=fake_mono,
            sleep_fn=fake_sleep,
        )


# ---------------------------------------------------------------------------
# SumoBridge Main Loop Tests (Adaptive, Fixed, Filtering, Shutdown)
# ---------------------------------------------------------------------------


def _make_config(tmp_path: Path, control_mode: str = "adaptive", sim_speed: float = 5.0) -> BridgeConfig:
    return BridgeConfig(
        network_dir=tmp_path / "networks" / "izmit",
        scenario="s1_surge",
        seed=1,
        control_mode=control_mode,
        sim_speed=sim_speed,
        sim_end=3600.0,
        kafka_bootstrap="kafka:9092",
        topic_raw="traffic.raw",
        topic_control="traffic.control",
        topic_events="traffic.events",
        run_id=f"s1_surge_{control_mode}_seed1",
        results_dir=tmp_path / "results" / f"s1_surge_{control_mode}_seed1",
        tls_ids=["J1", "J2"],
        lane_approaches={"N_J1_0": "N", "E_J1_0": "E", "S_J2_0": "S"},
        sumocfg_file=tmp_path / "networks" / "izmit" / "s1_surge.sumocfg",
    )


def test_bridge_adaptive_flow_publishes_raw_applies_control_and_emits_event(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, control_mode="adaptive", sim_speed=5.0)

    # Control messages arriving at step 2: one for another run (ignored), one for our run (applied)
    control_other_run = FakeKafkaMessage(
        {
            "run_id": "other_run",
            "tls_id": "J1",
            "old_program": "normal",
            "new_program": "ew_prio",
            "level": "HIGH",
            "reason": "other run",
            "window_last_ts": 1000.0,
            "emitted_at": 1001.0,
            "decided_at": 1001.2,
            "sim_time": 2.0,
            "applied": False,
        }
    )
    control_this_run = FakeKafkaMessage(
        {
            "run_id": cfg.run_id,
            "tls_id": "J1",
            "old_program": "normal",
            "new_program": "ns_prio",
            "level": "HIGH",
            "reason": "queue_ns >= 20 for 3 windows",
            "window_last_ts": 1700000001.0,
            "emitted_at": 1700000001.5,
            "decided_at": 1700000001.7,
            "sim_time": 2.0,
            "applied": False,
        }
    )

    consumer = FakeConsumer(step_messages={2: [control_other_run, control_this_run]})
    producer = FakeProducer(raise_buffer_error_once=True)
    # Include a duplicate lane ID in J1 to verify deduplication
    traci = FakeTraci(
        tls_lanes={"J1": ["N_J1_0", "N_J1_0", "E_J1_0"], "J2": ["S_J2_0"]},
        total_steps=3,
        consumer=consumer,
    )

    now = [1700000002.0]
    sleeps: list[float] = []

    def fake_time() -> float:
        now[0] += 0.01
        return now[0]

    def fake_mono() -> float:
        return 100.0

    bridge = SumoBridge(
        config=cfg,
        traci_mod=traci,
        producer=producer,
        consumer=consumer,
        time_fn=fake_time,
        monotonic_fn=fake_mono,
        sleep_fn=sleeps.append,
    )
    summary = bridge.run()

    # 3 steps * 3 unique lanes = 9 raw messages
    assert summary["steps"] == 3
    assert summary["raw_published"] == 9
    assert summary["controls_applied"] == 1

    # Startup initialized both J1 and J2 to 'normal', then step 2 switched J1 to 'ns_prio'
    assert traci.program_calls == [("J1", "normal"), ("J2", "normal"), ("J1", "ns_prio")]

    raw_msgs = [m for m in producer.produced if m["topic"] == "traffic.raw"]
    event_msgs = [m for m in producer.produced if m["topic"] == "traffic.events"]
    assert len(raw_msgs) == 9
    assert len(event_msgs) == 1

    # Verify SOZLESME.md traffic.raw schema
    first_raw = raw_msgs[0]
    assert first_raw["key"] == "J1"
    expected_raw_keys = {
        "run_id",
        "tls_id",
        "lane_id",
        "approach",
        "sim_time",
        "event_time",
        "ts_wall",
        "halting",
        "speed",
        "occupancy",
        "waiting",
        "veh",
    }
    assert set(first_raw["value"].keys()) == expected_raw_keys
    assert first_raw["value"]["run_id"] == cfg.run_id
    assert first_raw["value"]["approach"] == "N"
    assert first_raw["value"]["halting"] == 4

    # Verify SOZLESME.md traffic.events schema
    ev = event_msgs[0]
    assert ev["key"] == "J1"
    expected_event_keys = {
        "run_id",
        "tls_id",
        "old_program",
        "new_program",
        "reason",
        "window_last_ts",
        "emitted_at",
        "decided_at",
        "applied_at",
        "sim_time",
        "mode",
        "applied",
    }
    assert set(ev["value"].keys()) == expected_event_keys
    assert ev["value"]["new_program"] == "ns_prio"
    assert ev["value"]["mode"] == "adaptive"
    assert ev["value"]["applied"] is True
    assert ev["value"]["applied_at"] >= ev["value"]["decided_at"]

    # SIM_SPEED = 5 -> 0.2s sleep per step
    assert len(sleeps) == 3
    assert all(pytest.approx(0.2) == s for s in sleeps)

    # Clean shutdown verified
    assert producer.flush_calls == 1
    assert consumer.closed is True
    assert traci.closed is True
    assert cfg.results_dir.exists()


def test_bridge_fixed_mode_never_applies_control_commands(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, control_mode="fixed", sim_speed=0.0)
    cmd = FakeKafkaMessage(
        {
            "run_id": cfg.run_id,
            "tls_id": "J1",
            "old_program": "normal",
            "new_program": "ns_prio",
            "reason": "surge",
            "window_last_ts": 100.0,
            "emitted_at": 101.0,
            "decided_at": 101.1,
            "sim_time": 1.0,
            "applied": False,
        }
    )
    consumer = FakeConsumer(step_messages={1: [cmd]})
    producer = FakeProducer()
    traci = FakeTraci(tls_lanes={"J1": ["N_J1_0"]}, total_steps=2, consumer=consumer)

    bridge = SumoBridge(
        config=cfg,
        traci_mod=traci,
        producer=producer,
        consumer=consumer,
        sleep_fn=lambda _: None,
    )
    summary = bridge.run()

    assert summary["controls_applied"] == 0
    # Only the initial 'normal' program call happened; never 'ns_prio'
    assert traci.program_calls == [("J1", "normal")]
    event_msgs = [m for m in producer.produced if m["topic"] == "traffic.events"]
    assert event_msgs == []


def test_bridge_flushes_and_closes_cleanly_on_exception(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, control_mode="adaptive", sim_speed=0.0)
    consumer = FakeConsumer()
    producer = FakeProducer()
    traci = FakeTraci(tls_lanes={"J1": ["N_J1_0"]}, total_steps=5, fail_on_step=2)

    bridge = SumoBridge(
        config=cfg,
        traci_mod=traci,
        producer=producer,
        consumer=consumer,
        sleep_fn=lambda _: None,
    )

    with pytest.raises(RuntimeError, match="Simulated TraCI crash"):
        bridge.run()

    assert producer.flush_calls == 1
    assert consumer.closed is True
    assert traci.closed is True
