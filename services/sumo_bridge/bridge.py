"""SUMO Bridge service: bridges SUMO (via TraCI) and Apache Kafka (via confluent-kafka).

Responsibilities:
1. Read environment configuration (.env / env vars) and network config (networks/<net>/config.yaml).
2. Generate RUN_ID when omitted: `${SCENARIO}_${CONTROL_MODE}_seed${SEED}`.
3. Start headless SUMO with `--seed` and XML outputs under `results/<RUN_ID>/`.
4. Initialize all controlled traffic lights to the `normal` program.
5. At every 1-second simulation step:
   - Read controlled lane metrics (`halting`, `speed`, `occupancy`, `waiting`, `veh`) and
     publish JSON records to `traffic.raw` keyed by `tls_id`.
   - Non-blocking poll `traffic.control`; for commands matching `run_id`:
     - In `adaptive` mode: apply `traci.trafficlight.setProgram(...)` and publish confirmation
       to `traffic.events` with `applied_at`.
     - In `fixed` mode: ignore control commands (never call `setProgram`).
   - Pace simulation according to `SIM_SPEED`.
6. Retry until Kafka is ready; flush producer and cleanly close consumer & TraCI on exit.
"""

from __future__ import annotations

import json
import logging
import math
import os
import signal
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

import yaml
from dotenv import load_dotenv

logger = logging.getLogger("sumo_bridge")

VALID_APPROACHES = {"N", "S", "E", "W"}
VALID_CONTROL_MODES = {"fixed", "adaptive"}


@dataclass
class BridgeConfig:
    """Runtime configuration resolved from .env / environment and network config.yaml."""

    network_dir: Path
    scenario: str
    seed: int
    control_mode: str
    sim_speed: float
    sim_end: float
    kafka_bootstrap: str
    topic_raw: str
    topic_control: str
    topic_events: str
    run_id: str
    results_dir: Path
    sumo_binary: str = "sumo"
    default_program: str = "normal"
    tls_ids: list[str] = field(default_factory=list)
    lane_approaches: dict[str, str] = field(default_factory=dict)
    net_file: Path | None = None
    sumocfg_file: Path | None = None
    kafka_retry_interval_sec: float = 2.0
    kafka_retry_timeout_sec: float = 120.0
    max_control_per_step: int = 100
    consumer_group_id: str = ""

    def __post_init__(self) -> None:
        if not self.consumer_group_id:
            self.consumer_group_id = f"sumo-bridge-{self.run_id}"


def parse_network_config(raw_cfg: Mapping[str, Any] | None) -> tuple[list[str], dict[str, str], dict[str, Any]]:
    """Parse flexible `networks/<net>/config.yaml` schemas into (tls_ids, lane_approaches, meta).

    Supported `lane_approaches` / `approaches` layouts:
    1. Flat lane map: `{"lane_1": "N", "lane_2": "S"}`
    2. Per-TLS lane map: `{"J1": {"lane_1": "N", "lane_2": "S"}}`
    3. Per-TLS direction-to-lanes map: `{"J1": {"N": ["lane_1"], "S": ["lane_2"]}}`
    4. Direction-to-lanes map: `{"N": ["lane_1"], "S": ["lane_2"]}`
    5. Embedded inside `intersections` / `junctions` list of dicts.
    """
    default_meta: dict[str, Any] = {
        "default_program": "normal",
        "net_file": "net.net.xml",
        "scenarios": {},
    }
    if not raw_cfg:
        return [], {}, default_meta

    tls_ids: list[str] = []
    lane_approaches: dict[str, str] = {}

    def _add_approach(lane_id: str, direction: str) -> None:
        norm = str(direction).strip().upper()
        if norm in VALID_APPROACHES:
            lane_approaches[str(lane_id)] = norm

    def _ingest_approach_block(block: Any) -> None:
        if not isinstance(block, Mapping):
            return
        for key, val in block.items():
            key_str = str(key)
            key_upper = key_str.strip().upper()
            if isinstance(val, str):
                # {"lane_1": "N"}
                _add_approach(key_str, val)
            elif isinstance(val, list) and key_upper in VALID_APPROACHES:
                # {"N": ["lane_1", "lane_2"]}
                for lane_id in val:
                    _add_approach(str(lane_id), key_upper)
            elif isinstance(val, Mapping):
                # {"J1": {"lane_1": "N"}} or {"J1": {"N": ["lane_1"]}}
                _ingest_approach_block(val)

    # 1. Extract TLS IDs
    raw_tls = raw_cfg.get("tls_ids") or raw_cfg.get("intersections") or raw_cfg.get("junctions") or []
    if isinstance(raw_tls, Mapping):
        for tid, tdata in raw_tls.items():
            tls_ids.append(str(tid))
            if isinstance(tdata, Mapping):
                _ingest_approach_block(tdata.get("approaches") or tdata.get("lane_approaches") or tdata.get("lanes"))
    elif isinstance(raw_tls, list):
        for item in raw_tls:
            if isinstance(item, str):
                tls_ids.append(item)
            elif isinstance(item, Mapping) and "id" in item:
                tls_ids.append(str(item["id"]))
                _ingest_approach_block(item.get("approaches") or item.get("lane_approaches") or item.get("lanes"))

    # 1b. Per-junction details (networks/<net>/config.yaml: junctions.<id>.approaches / lane_approaches)
    junctions = raw_cfg.get("junctions")
    if isinstance(junctions, Mapping) and junctions is not raw_tls:
        for tid, tdata in junctions.items():
            if str(tid) not in tls_ids:
                tls_ids.append(str(tid))
            if isinstance(tdata, Mapping):
                _ingest_approach_block(tdata.get("lane_approaches"))
                _ingest_approach_block(tdata.get("approaches"))

    # 2. Top-level approach maps
    for field_name in ("lane_approaches", "approaches", "lane_directions"):
        _ingest_approach_block(raw_cfg.get(field_name))

    meta: dict[str, Any] = {
        "default_program": str(raw_cfg.get("default_program", "normal")),
        "net_file": raw_cfg.get("net_file", "net.net.xml"),
        "scenarios": raw_cfg.get("scenarios", {}),
    }
    return tls_ids, lane_approaches, meta


def resolve_sumocfg_path(network_dir: Path, scenario: str, scenarios_meta: Any = None) -> Path:
    """Resolve the `.sumocfg` path for a given network directory and scenario."""
    if isinstance(scenarios_meta, Mapping) and scenario in scenarios_meta:
        entry = scenarios_meta[scenario]
        if isinstance(entry, str) and entry.endswith(".sumocfg"):
            return network_dir / entry
        if isinstance(entry, Mapping) and entry.get("sumocfg"):
            return network_dir / str(entry["sumocfg"])

    direct = network_dir / f"{scenario}.sumocfg"
    if direct.exists():
        return direct
    nested = network_dir / "scenarios" / f"{scenario}.sumocfg"
    if nested.exists():
        return nested
    return direct


def load_config(
    env_file: Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> BridgeConfig:
    """Load BridgeConfig from `.env` + environment variables + `networks/<net>/config.yaml`."""
    if environ is None:
        load_dotenv(dotenv_path=env_file, override=False)
        env = os.environ
    else:
        env = environ

    network_dir = Path(env.get("NETWORK_DIR", "networks/izmit"))
    scenario = env.get("SCENARIO", "s0_normal").strip()
    seed = int(env.get("SEED", "1"))
    control_mode = env.get("CONTROL_MODE", "adaptive").strip().lower()
    if control_mode not in VALID_CONTROL_MODES:
        raise ValueError(f"Invalid CONTROL_MODE={control_mode!r}; expected one of {sorted(VALID_CONTROL_MODES)}")

    sim_speed = float(env.get("SIM_SPEED", "5"))
    sim_end = float(env.get("SIM_END", "3600"))
    kafka_bootstrap = env.get("KAFKA_BOOTSTRAP", "kafka:9092").strip()
    topic_raw = env.get("TOPIC_RAW", "traffic.raw").strip()
    topic_control = env.get("TOPIC_CONTROL", "traffic.control").strip()
    topic_events = env.get("TOPIC_EVENTS", "traffic.events").strip()

    run_id = env.get("RUN_ID", "").strip()
    if not run_id:
        run_id = f"{scenario}_{control_mode}_seed{seed}"

    results_root = Path(env.get("RESULTS_DIR", "results"))
    sumo_binary = env.get("SUMO_BINARY", "sumo").strip()
    kafka_retry_interval = float(env.get("KAFKA_RETRY_INTERVAL_SEC", "2.0"))
    kafka_retry_timeout = float(env.get("KAFKA_RETRY_TIMEOUT_SEC", "120.0"))
    consumer_group_id = env.get("KAFKA_GROUP_ID", "").strip()

    raw_yaml: dict[str, Any] = {}
    config_yaml_path = network_dir / "config.yaml"
    if config_yaml_path.exists():
        with config_yaml_path.open("r", encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh)
            if isinstance(loaded, dict):
                raw_yaml = loaded
    else:
        logger.warning("Network config file not found at %s; using defaults and auto-discovery.", config_yaml_path)

    tls_ids, lane_approaches, meta = parse_network_config(raw_yaml)
    net_file = network_dir / str(meta["net_file"])
    sumocfg_file = resolve_sumocfg_path(network_dir, scenario, meta.get("scenarios"))

    return BridgeConfig(
        network_dir=network_dir,
        scenario=scenario,
        seed=seed,
        control_mode=control_mode,
        sim_speed=sim_speed,
        sim_end=sim_end,
        kafka_bootstrap=kafka_bootstrap,
        topic_raw=topic_raw,
        topic_control=topic_control,
        topic_events=topic_events,
        run_id=run_id,
        results_dir=results_root / run_id,
        sumo_binary=sumo_binary,
        default_program=str(meta["default_program"]),
        tls_ids=tls_ids,
        lane_approaches=lane_approaches,
        net_file=net_file,
        sumocfg_file=sumocfg_file,
        kafka_retry_interval_sec=kafka_retry_interval,
        kafka_retry_timeout_sec=kafka_retry_timeout,
        consumer_group_id=consumer_group_id,
    )


def compute_approach_from_shape(shape: Sequence[tuple[float, float]]) -> str:
    """Infer intersection approach (`N`, `S`, `E`, `W`) from a lane polyline.

    Uses the final approaching segment `(x1, y1) -> (x2, y2)` toward the stop line.
    Traffic engineering convention:
    - Vehicles heading South (dy < 0, |dy| >= |dx|) enter from the North approach (`N`).
    - Vehicles heading North (dy > 0, |dy| >= |dx|) enter from the South approach (`S`).
    - Vehicles heading West  (dx < 0, |dx| >  |dy|) enter from the East approach (`E`).
    - Vehicles heading East  (dx > 0, |dx| >  |dy|) enter from the West approach (`W`).
    """
    if len(shape) < 2:
        return "UNKNOWN"

    x2, y2 = shape[-1]
    dx, dy = 0.0, 0.0
    for idx in range(len(shape) - 2, -1, -1):
        x1, y1 = shape[idx]
        dx = float(x2) - float(x1)
        dy = float(y2) - float(y1)
        if not (math.isclose(dx, 0.0, abs_tol=1e-9) and math.isclose(dy, 0.0, abs_tol=1e-9)):
            break
    else:
        return "UNKNOWN"

    if abs(dy) >= abs(dx):
        return "N" if dy < 0 else "S"
    return "E" if dx < 0 else "W"


def resolve_lane_approaches(
    lanes: Sequence[str],
    config_map: Mapping[str, str],
    net_file: Path | None = None,
    sumolib_mod: Any = None,
) -> dict[str, str]:
    """Map each lane ID to `N`/`S`/`E`/`W` using config.yaml first, then sumolib lane angle."""
    resolved: dict[str, str] = {}
    missing: list[str] = []

    for lane_id in lanes:
        if lane_id in config_map and config_map[lane_id] in VALID_APPROACHES:
            resolved[lane_id] = config_map[lane_id]
        else:
            missing.append(lane_id)

    if not missing:
        return resolved

    net = None
    if net_file is not None and Path(net_file).exists():
        try:
            if sumolib_mod is None:
                import sumolib as sumolib_mod  # type: ignore[no-redef]
            net = sumolib_mod.net.readNet(str(net_file))
        except Exception as exc:
            logger.warning("Could not load SUMO net %s via sumolib: %s", net_file, exc)

    for lane_id in missing:
        approach = "UNKNOWN"
        if net is not None:
            try:
                lane_obj = net.getLane(lane_id)
                if lane_obj is not None:
                    approach = compute_approach_from_shape(lane_obj.getShape())
            except Exception as exc:
                logger.warning("Failed to compute approach for lane %s via sumolib: %s", lane_id, exc)
        if approach == "UNKNOWN":
            logger.warning("Approach for lane %s could not be determined; using UNKNOWN.", lane_id)
        resolved[lane_id] = approach

    return resolved


def build_sumo_cmd(config: BridgeConfig) -> list[str]:
    """Construct the headless SUMO CLI command with seed and XML output files."""
    if config.sumocfg_file is None:
        raise ValueError("sumocfg_file must be configured before starting SUMO.")

    gui_args: list[str] = []
    if "gui" in Path(config.sumo_binary).name.lower():
        # sumo-gui: start immediately, close at the end; the bridge itself paces the run (SIM_SPEED).
        gui_args = ["--start", "--quit-on-end"]
    return [
        config.sumo_binary,
        *gui_args,
        "-c",
        str(config.sumocfg_file),
        "--seed",
        str(config.seed),
        "--step-length",
        "1.0",
        "--end",
        str(int(config.sim_end)),
        "--tripinfo-output",
        str(config.results_dir / "tripinfo.xml"),
        "--summary-output",
        str(config.results_dir / "summary.xml"),
        "--queue-output",
        str(config.results_dir / "queue.xml"),
        "--no-step-log",
        "true",
    ]


def wait_for_kafka(
    client: Any,
    timeout_sec: float = 120.0,
    retry_interval_sec: float = 2.0,
    monotonic_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    """Block until Kafka broker metadata is reachable, retrying on transient errors."""
    deadline = monotonic_fn() + timeout_sec
    attempt = 0
    last_error: Exception | None = None

    while True:
        attempt += 1
        try:
            metadata = client.list_topics(timeout=min(5.0, max(1.0, retry_interval_sec)))
            brokers = getattr(metadata, "brokers", None)
            if brokers is None or len(brokers) > 0:
                logger.info("Kafka is ready (attempt %d).", attempt)
                return
            last_error = RuntimeError("Kafka metadata returned 0 brokers.")
        except Exception as exc:
            last_error = exc

        now = monotonic_fn()
        if now >= deadline:
            raise TimeoutError(
                f"Kafka did not become ready within {timeout_sec:.1f}s (attempts={attempt}): {last_error}"
            ) from last_error

        sleep_duration = min(retry_interval_sec, max(0.0, deadline - now))
        logger.info("Waiting for Kafka (attempt %d): %s", attempt, last_error)
        sleep_fn(sleep_duration)


def _create_kafka_clients(config: BridgeConfig) -> tuple[Any, Any]:
    """Instantiate confluent-kafka Producer and Consumer."""
    from confluent_kafka import Consumer, Producer  # type: ignore[import-not-found]

    producer = Producer(
        {
            "bootstrap.servers": config.kafka_bootstrap,
            "client.id": f"sumo-bridge-producer-{config.run_id}",
            "acks": "1",
            "linger.ms": 5,
        }
    )
    consumer = Consumer(
        {
            "bootstrap.servers": config.kafka_bootstrap,
            "group.id": config.consumer_group_id,
            "client.id": f"sumo-bridge-consumer-{config.run_id}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    return producer, consumer


class SumoBridge:
    """Main TraCI <-> Kafka bridge controller."""

    def __init__(
        self,
        config: BridgeConfig,
        traci_mod: Any = None,
        sumolib_mod: Any = None,
        producer: Any = None,
        consumer: Any = None,
        time_fn: Callable[[], float] = time.time,
        monotonic_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config
        self._traci = traci_mod
        self._sumolib = sumolib_mod
        self._producer = producer
        self._consumer = consumer
        self._time = time_fn
        self._monotonic = monotonic_fn
        self._sleep = sleep_fn

        self._stop_requested = False
        self._traci_started = False
        self.tls_ids: list[str] = []
        self.controlled_lanes: dict[str, list[str]] = {}
        self.lane_approaches: dict[str, str] = {}
        self.current_programs: dict[str, str] = {}

    def request_stop(self) -> None:
        """Signal the bridge loop to terminate gracefully after the current step."""
        self._stop_requested = True

    def _ensure_dependencies(self) -> None:
        if self._traci is None:
            import traci  # type: ignore[import-not-found]

            self._traci = traci
        if self._producer is None or self._consumer is None:
            prod, cons = _create_kafka_clients(self.config)
            if self._producer is None:
                self._producer = prod
            if self._consumer is None:
                self._consumer = cons

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            logger.error("Kafka delivery failed for topic=%s: %s", getattr(msg, "topic", lambda: "?")(), err)

    def _produce_json(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        encoded_key = key.encode("utf-8")
        encoded_val = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        try:
            self._producer.produce(
                topic=topic,
                key=encoded_key,
                value=encoded_val,
                on_delivery=self._on_delivery,
            )
        except BufferError:
            self._producer.poll(0.1)
            self._producer.produce(
                topic=topic,
                key=encoded_key,
                value=encoded_val,
                on_delivery=self._on_delivery,
            )

    def _init_traffic_lights(self) -> None:
        available_tls = list(self._traci.trafficlight.getIDList())
        if self.config.tls_ids:
            self.tls_ids = [tid for tid in self.config.tls_ids if tid in available_tls]
            missing_tls = [tid for tid in self.config.tls_ids if tid not in available_tls]
            if missing_tls:
                logger.warning("Configured TLS IDs not found in SUMO network: %s", missing_tls)
            if not self.tls_ids:
                logger.warning("None of the configured TLS IDs matched SUMO; falling back to all: %s", available_tls)
                self.tls_ids = available_tls
        else:
            self.tls_ids = available_tls

        all_lanes: list[str] = []
        for tls_id in self.tls_ids:
            # Set every intersection to the initial 'normal' program
            self._traci.trafficlight.setProgram(tls_id, self.config.default_program)
            self.current_programs[tls_id] = self.config.default_program

            # Deduplicate controlled lanes while preserving deterministic order
            raw_lanes = self._traci.trafficlight.getControlledLanes(tls_id)
            unique_lanes = list(dict.fromkeys(raw_lanes))
            self.controlled_lanes[tls_id] = unique_lanes
            all_lanes.extend(unique_lanes)

        self.lane_approaches = resolve_lane_approaches(
            lanes=list(dict.fromkeys(all_lanes)),
            config_map=self.config.lane_approaches,
            net_file=self.config.net_file,
            sumolib_mod=self._sumolib,
        )

    def _publish_lane_metrics(self, run_start: float, sim_time: float) -> int:
        lane_api = self._traci.lane
        event_time = float(run_start + sim_time)
        count = 0

        for tls_id in self.tls_ids:
            for lane_id in self.controlled_lanes[tls_id]:
                record = {
                    "run_id": self.config.run_id,
                    "tls_id": tls_id,
                    "lane_id": lane_id,
                    "approach": self.lane_approaches.get(lane_id, "UNKNOWN"),
                    "sim_time": float(sim_time),
                    "event_time": event_time,
                    "ts_wall": float(self._time()),
                    "halting": int(lane_api.getLastStepHaltingNumber(lane_id)),
                    "speed": float(lane_api.getLastStepMeanSpeed(lane_id)),
                    "occupancy": float(lane_api.getLastStepOccupancy(lane_id)),
                    "waiting": float(lane_api.getWaitingTime(lane_id)),
                    "veh": int(lane_api.getLastStepVehicleNumber(lane_id)),
                }
                self._produce_json(self.config.topic_raw, key=tls_id, payload=record)
                count += 1

        self._producer.poll(0)
        return count

    def _poll_and_apply_controls(self, sim_time: float) -> int:
        applied_count = 0

        for _ in range(self.config.max_control_per_step):
            msg = self._consumer.poll(timeout=0.0)
            if msg is None:
                break

            err = msg.error()
            if err is not None:
                # Ignore normal EOF errors, log others
                err_name = getattr(err, "name", lambda: str(err))()
                if "PARTITION_EOF" not in str(err_name):
                    logger.warning("Kafka consumer error on %s: %s", self.config.topic_control, err)
                continue

            raw_value = msg.value()
            if raw_value is None:
                continue

            try:
                text = raw_value.decode("utf-8") if isinstance(raw_value, (bytes, bytearray)) else str(raw_value)
                cmd = json.loads(text)
            except Exception as exc:
                logger.warning("Malformed JSON on %s: %s", self.config.topic_control, exc)
                continue

            if not isinstance(cmd, dict):
                continue

            # Filter strictly by our run_id
            if cmd.get("run_id") != self.config.run_id:
                continue

            # In fixed mode, never apply control commands
            if self.config.control_mode == "fixed":
                logger.debug("CONTROL_MODE=fixed; ignoring control command for tls=%s", cmd.get("tls_id"))
                continue

            tls_id = cmd.get("tls_id")
            new_program = cmd.get("new_program") or cmd.get("program")
            if not tls_id or not new_program or tls_id not in self.controlled_lanes:
                logger.warning("Ignoring invalid control command: tls_id=%r new_program=%r", tls_id, new_program)
                continue

            old_program = cmd.get("old_program") or self.current_programs.get(tls_id, self.config.default_program)
            applied = False
            reason = str(cmd.get("reason", ""))

            try:
                self._traci.trafficlight.setProgram(tls_id, str(new_program))
                self.current_programs[tls_id] = str(new_program)
                applied = True
                applied_count += 1
            except Exception as exc:
                logger.error("Failed to apply setProgram(%s, %s): %s", tls_id, new_program, exc)
                reason = f"{reason}; apply_error={exc}" if reason else f"apply_error={exc}"

            applied_at = float(self._time())
            event = {
                "run_id": self.config.run_id,
                "tls_id": tls_id,
                "old_program": old_program,
                "new_program": str(new_program),
                "reason": reason,
                "window_last_ts": cmd.get("window_last_ts"),
                "emitted_at": cmd.get("emitted_at"),
                "decided_at": cmd.get("decided_at"),
                "applied_at": applied_at,
                "sim_time": float(sim_time),
                "mode": self.config.control_mode,
                "applied": applied,
            }
            self._produce_json(self.config.topic_events, key=tls_id, payload=event)

        self._producer.poll(0)
        return applied_count

    def _pace_step(self, step_started_mono: float) -> None:
        if self.config.sim_speed <= 0:
            return
        target_interval = 1.0 / self.config.sim_speed
        elapsed = self._monotonic() - step_started_mono
        remaining = target_interval - elapsed
        if remaining > 0:
            self._sleep(remaining)

    def run(self) -> dict[str, Any]:
        """Run the full bridge lifecycle from Kafka wait through clean shutdown."""
        self._ensure_dependencies()
        self.config.results_dir.mkdir(parents=True, exist_ok=True)

        wait_for_kafka(
            client=self._producer,
            timeout_sec=self.config.kafka_retry_timeout_sec,
            retry_interval_sec=self.config.kafka_retry_interval_sec,
            monotonic_fn=self._monotonic,
            sleep_fn=self._sleep,
        )

        self._consumer.subscribe([self.config.topic_control])

        sumo_cmd = build_sumo_cmd(self.config)
        logger.info(
            "Starting SUMO bridge run_id=%s mode=%s seed=%d cmd=%s",
            self.config.run_id,
            self.config.control_mode,
            self.config.seed,
            " ".join(sumo_cmd),
        )

        steps_executed = 0
        raw_published = 0
        controls_applied = 0

        try:
            self._traci.start(sumo_cmd)
            self._traci_started = True
            self._init_traffic_lights()

            run_start = float(self._time())

            while not self._stop_requested and self._traci.simulation.getMinExpectedNumber() > 0:
                step_started = self._monotonic()
                self._traci.simulationStep()
                sim_time = float(self._traci.simulation.getTime())
                steps_executed += 1

                raw_published += self._publish_lane_metrics(run_start=run_start, sim_time=sim_time)
                controls_applied += self._poll_and_apply_controls(sim_time=sim_time)

                if sim_time >= self.config.sim_end:
                    break

                self._pace_step(step_started)
        finally:
            self._shutdown()

        summary = {
            "run_id": self.config.run_id,
            "steps": steps_executed,
            "raw_published": raw_published,
            "controls_applied": controls_applied,
        }
        logger.info("SUMO bridge finished: %s", summary)
        return summary

    def _shutdown(self) -> None:
        if self._producer is not None:
            try:
                remaining = self._producer.flush(timeout=10.0)
                if remaining:
                    logger.warning("Kafka producer flush finished with %d undelivered messages.", remaining)
            except Exception as exc:
                logger.error("Error flushing Kafka producer: %s", exc)

        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception as exc:
                logger.error("Error closing Kafka consumer: %s", exc)

        if self._traci is not None and self._traci_started:
            try:
                self._traci.close()
            except Exception as exc:
                logger.error("Error closing TraCI: %s", exc)
            finally:
                self._traci_started = False


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    config = load_config()
    bridge = SumoBridge(config=config)

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %d; stopping SUMO bridge cleanly...", signum)
        bridge.request_stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    bridge.run()


if __name__ == "__main__":
    main()
