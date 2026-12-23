"""Comprehensive unit tests for Phase 5 Decision Service (Kafka-independent)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

# Allow running pytest from repo root or services/decision directory
DECISION_DIR = Path(__file__).resolve().parents[1]
if str(DECISION_DIR) not in sys.path:
    sys.path.insert(0, str(DECISION_DIR))

from decision import (  # noqa: E402
    AggregatedWindow,
    DecisionConfig,
    DecisionEngine,
    WindowAggregator,
    load_config,
    parse_metric_message,
    parse_timestamp_to_epoch_sec,
)


def make_window(
    *,
    run_id: str = "s1_surge_adaptive_seed1",
    tls_id: str = "J1",
    sim_time: float = 100.0,
    queue_ns: float = 5.0,
    queue_ew: float = 5.0,
    wait_ns: float = 10.0,
    wait_ew: float = 10.0,
    window_last_ts: float = 1700000100.0,
    emitted_at: float = 1700000102.0,
) -> AggregatedWindow:
    return AggregatedWindow(
        run_id=run_id,
        tls_id=tls_id,
        window_start=window_last_ts - 10.0,
        window_end=window_last_ts,
        sim_time=sim_time,
        queue_ns=queue_ns,
        queue_ew=queue_ew,
        wait_ns=wait_ns,
        wait_ew=wait_ew,
        wait=max(wait_ns, wait_ew),
        window_last_ts=window_last_ts,
        emitted_at=emitted_at,
        approaches_present=frozenset({"N", "S", "E", "W"}),
    )


def make_raw_metric(
    *,
    run_id: str = "r1",
    tls_id: str = "J1",
    approach: str = "N",
    window_start: object = 1700000000000,
    window_end: object = 1700000010000,
    sim_time_end: float = 10.0,
    queue_avg: float = 5.0,
    queue_max: float = 8.0,
    wait_avg: float = 12.0,
    last_ts_wall: float = 1700000010.0,
    emitted_at: float = 1700000012.2,
) -> dict[str, object]:
    return {
        "run_id": run_id,
        "tls_id": tls_id,
        "approach": approach,
        "window_start": window_start,
        "window_end": window_end,
        "sim_time_end": sim_time_end,
        "queue_avg": queue_avg,
        "queue_max": queue_max,
        "wait_avg": wait_avg,
        "speed_avg": 8.5,
        "occ_avg": 0.25,
        "veh_avg": 6.0,
        "n_records": 20,
        "last_ts_wall": last_ts_wall,
        "emitted_at": emitted_at,
    }


# ---------------------------------------------------------------------------
# 1. Consecutive windows (N_CONSEC) & reset behavior
# ---------------------------------------------------------------------------


def test_consecutive_windows_reset_prevents_premature_switch() -> None:
    cfg = DecisionConfig(q_high=20.0, q_high_exit=14.0, n_consec=3, min_hold_sec=60.0)
    engine = DecisionEngine(cfg, clock=lambda: 1700000200.0)

    # 2 high windows -> not enough yet
    assert engine.evaluate(make_window(sim_time=10, queue_ns=22, queue_ew=4)) is None
    assert engine.get_state("s1_surge_adaptive_seed1", "J1").high_count == 1
    assert engine.evaluate(make_window(sim_time=20, queue_ns=24, queue_ew=4)) is None
    assert engine.get_state("s1_surge_adaptive_seed1", "J1").high_count == 2

    # 1 window below Q_HIGH -> streak must reset to 0!
    assert engine.evaluate(make_window(sim_time=30, queue_ns=15, queue_ew=4)) is None
    state = engine.get_state("s1_surge_adaptive_seed1", "J1")
    assert state.high_count == 0
    assert state.level == "MEDIUM"
    assert state.program == "normal"

    # Next 2 high windows still shouldn't trigger (streak restarted)
    assert engine.evaluate(make_window(sim_time=40, queue_ns=25, queue_ew=4)) is None
    assert engine.evaluate(make_window(sim_time=50, queue_ns=25, queue_ew=4)) is None
    assert engine.get_state("s1_surge_adaptive_seed1", "J1").high_count == 2

    # 3rd consecutive high window triggers ns_prio
    out = engine.evaluate(make_window(sim_time=60, queue_ns=25, queue_ew=4))
    assert out is not None
    assert out.topic == "traffic.control"
    assert out.key == "J1"
    assert out.payload["old_program"] == "normal"
    assert out.payload["new_program"] == "ns_prio"
    assert out.payload["level"] == "HIGH"
    assert out.payload["applied"] is False


def test_wait_threshold_can_trigger_high_level() -> None:
    cfg = DecisionConfig(q_high=20.0, wait_high=60.0, n_consec=3)
    engine = DecisionEngine(cfg, clock=lambda: 1700000500.0)

    # Queue is below Q_HIGH (12 < 20), but wait >= 60s for 3 consecutive windows
    for t in (10, 20):
        assert (
            engine.evaluate(
                make_window(sim_time=t, queue_ns=8, queue_ew=12, wait_ew=65.0)
            )
            is None
        )
    out = engine.evaluate(make_window(sim_time=30, queue_ns=8, queue_ew=12, wait_ew=70.0))
    assert out is not None
    assert out.payload["new_program"] == "ew_prio"
    assert out.payload["level"] == "HIGH"


# ---------------------------------------------------------------------------
# 2. Hysteresis & anti-flapping
# ---------------------------------------------------------------------------


def test_hysteresis_prevents_flapping_in_deadband() -> None:
    cfg = DecisionConfig(
        q_high=20.0,
        q_high_exit=14.0,
        wait_high=60.0,
        wait_high_exit=42.0,
        n_consec=3,
        min_hold_sec=60.0,
    )
    engine = DecisionEngine(cfg, clock=lambda: 1700001000.0)

    # Oscillating queue around Q_HIGH=20 (stays above Q_HIGH_EXIT=14 after entering HIGH)
    queues = [22, 23, 21, 18, 15, 22, 16, 15, 19, 14.5, 20, 15]
    decisions = []
    for idx, q_ns in enumerate(queues):
        out = engine.evaluate(
            make_window(sim_time=100 + idx * 10, queue_ns=q_ns, queue_ew=3, wait_ns=20)
        )
        if out is not None:
            decisions.append(out)

    # Only the initial transition normal -> ns_prio should happen; zero flapping!
    assert len(decisions) == 1
    assert decisions[0].payload["new_program"] == "ns_prio"
    assert engine.get_state("s1_surge_adaptive_seed1", "J1").level == "HIGH"

    # Now drop <= Q_HIGH_EXIT (14) and wait <= WAIT_HIGH_EXIT (42) after MIN_HOLD_SEC
    # Leaving HIGH into MEDIUM keeps the priority plan (13.5 >= Q_LOW=8)
    medium_out = engine.evaluate(
        make_window(sim_time=300, queue_ns=13.5, queue_ew=3, wait_ns=25)
    )
    assert medium_out is None
    assert engine.get_state("s1_surge_adaptive_seed1", "J1").level == "MEDIUM"

    # Once the load is LOW the plan returns to normal
    exit_out = engine.evaluate(
        make_window(sim_time=310, queue_ns=4, queue_ew=3, wait_ns=10)
    )
    assert exit_out is not None
    assert exit_out.payload["old_program"] == "ns_prio"
    assert exit_out.payload["new_program"] == "normal"
    assert exit_out.payload["level"] == "LOW"


def test_hysteresis_requires_both_queue_and_wait_below_exit() -> None:
    cfg = DecisionConfig(q_high=20.0, q_high_exit=14.0, wait_high=60.0, wait_high_exit=42.0, n_consec=2, min_hold_sec=30.0)
    engine = DecisionEngine(cfg, clock=lambda: 1700001000.0)

    # Enter HIGH
    engine.evaluate(make_window(sim_time=10, queue_ns=25, queue_ew=5, wait_ns=70))
    out = engine.evaluate(make_window(sim_time=20, queue_ns=25, queue_ew=5, wait_ns=70))
    assert out is not None and out.payload["new_program"] == "ns_prio"

    # Queue dropped to 10 (<=14), but wait is still 50 (>42) -> stay HIGH
    assert (
        engine.evaluate(make_window(sim_time=100, queue_ns=10, queue_ew=5, wait_ns=50))
        is None
    )
    assert engine.get_state("s1_surge_adaptive_seed1", "J1").level == "HIGH"

    # Wait also drops to 20 (<=42) and queue is 5 (<8) -> exit to LOW / normal
    exit_out = engine.evaluate(
        make_window(sim_time=110, queue_ns=5, queue_ew=3, wait_ns=20)
    )
    assert exit_out is not None
    assert exit_out.payload["new_program"] == "normal"
    assert exit_out.payload["level"] == "LOW"


# ---------------------------------------------------------------------------
# 3. Minimum hold time (MIN_HOLD_SEC in simulation seconds)
# ---------------------------------------------------------------------------


def test_min_hold_sec_blocks_early_change_and_allows_after_elapsed() -> None:
    cfg = DecisionConfig(q_high=20.0, q_high_exit=14.0, n_consec=2, min_hold_sec=60.0)
    engine = DecisionEngine(cfg, clock=lambda: 1700002000.0)

    # Switch to ns_prio at sim_time=100
    assert engine.evaluate(make_window(sim_time=90, queue_ns=25, queue_ew=2)) is None
    first = engine.evaluate(make_window(sim_time=100, queue_ns=25, queue_ew=2))
    assert first is not None and first.payload["new_program"] == "ns_prio"

    # Traffic clears completely at sim_time=110..150 -> blocked by MIN_HOLD_SEC (60s)
    for t in (110, 120, 140, 159.9):
        assert engine.evaluate(make_window(sim_time=t, queue_ns=2, queue_ew=2)) is None
        assert engine.get_state("s1_surge_adaptive_seed1", "J1").program == "ns_prio"

    # At sim_time=160.0 (160 - 100 >= 60) -> allowed to return to normal
    revert = engine.evaluate(make_window(sim_time=160.0, queue_ns=2, queue_ew=2))
    assert revert is not None
    assert revert.payload["old_program"] == "ns_prio"
    assert revert.payload["new_program"] == "normal"


def test_min_hold_sec_also_guards_direction_switch() -> None:
    cfg = DecisionConfig(q_high=20.0, q_high_exit=14.0, n_consec=2, min_hold_sec=60.0)
    engine = DecisionEngine(cfg, clock=lambda: 1700002000.0)

    # Enter ns_prio at sim_time=100
    engine.evaluate(make_window(sim_time=90, queue_ns=25, queue_ew=5))
    assert engine.evaluate(make_window(sim_time=100, queue_ns=25, queue_ew=5)) is not None

    # EW suddenly overtakes NS at sim_time=130 -> blocked until 160
    assert engine.evaluate(make_window(sim_time=130, queue_ns=15, queue_ew=30)) is None

    # At sim_time=160 -> direction switches ns_prio -> ew_prio
    switch = engine.evaluate(make_window(sim_time=160, queue_ns=15, queue_ew=30))
    assert switch is not None
    assert switch.payload["old_program"] == "ns_prio"
    assert switch.payload["new_program"] == "ew_prio"


# ---------------------------------------------------------------------------
# 4. State isolation (run_id + tls_id) and CONTROL_MODE (adaptive vs fixed)
# ---------------------------------------------------------------------------


def test_state_resets_for_new_run_id_and_isolates_intersections() -> None:
    cfg = DecisionConfig(n_consec=2, min_hold_sec=60.0)
    engine = DecisionEngine(cfg, clock=lambda: 1700003000.0)

    # Run 1, J1 enters ns_prio at sim_time=20
    engine.evaluate(make_window(run_id="run_1", tls_id="J1", sim_time=10, queue_ns=25))
    out1 = engine.evaluate(
        make_window(run_id="run_1", tls_id="J1", sim_time=20, queue_ns=25)
    )
    assert out1 is not None and out1.payload["new_program"] == "ns_prio"

    # Run 1, J2 is unaffected (still normal, high_count=0)
    assert engine.get_state("run_1", "J2").program == "normal"
    assert engine.get_state("run_1", "J2").high_count == 0

    # Run 2, J1 starts fresh (must not inherit run_1's ns_prio or last_change_sim_time=20)
    assert (
        engine.evaluate(
            make_window(run_id="run_2", tls_id="J1", sim_time=10, queue_ns=25)
        )
        is None
    )
    out2 = engine.evaluate(
        make_window(run_id="run_2", tls_id="J1", sim_time=20, queue_ns=25)
    )
    assert out2 is not None
    assert out2.payload["run_id"] == "run_2"
    assert out2.payload["old_program"] == "normal"
    assert out2.payload["new_program"] == "ns_prio"


def test_fixed_mode_emits_to_events_not_control_with_applied_false() -> None:
    cfg = DecisionConfig(control_mode="fixed", n_consec=2)
    engine = DecisionEngine(cfg, clock=lambda: 1700004000.5)

    assert engine.evaluate(make_window(run_id="s1_fixed_seed1", sim_time=10, queue_ew=25)) is None
    out = engine.evaluate(
        make_window(
            run_id="s1_fixed_seed1",
            sim_time=20,
            queue_ns=4,
            queue_ew=25,
            window_last_ts=1700003998.0,
            emitted_at=1700004000.0,
        )
    )
    assert out is not None
    assert out.topic == "traffic.events"
    assert out.key == "J1"
    p = out.payload
    assert p["run_id"] == "s1_fixed_seed1"
    assert p["tls_id"] == "J1"
    assert p["old_program"] == "normal"
    assert p["new_program"] == "ew_prio"
    assert p["mode"] == "fixed"
    assert p["applied"] is False
    assert p["applied_at"] == 0.0
    assert p["window_last_ts"] == 1700003998.0
    assert p["emitted_at"] == 1700004000.0
    assert p["decided_at"] == 1700004000.5
    assert p["sim_time"] == 20


def test_tie_breaker_keeps_existing_priority_without_flapping() -> None:
    cfg = DecisionConfig(n_consec=2, min_hold_sec=0.0)
    engine = DecisionEngine(cfg, clock=lambda: 1700005000.0)

    # Enter ew_prio first
    engine.evaluate(make_window(sim_time=10, queue_ns=10, queue_ew=25))
    out = engine.evaluate(make_window(sim_time=20, queue_ns=10, queue_ew=25))
    assert out is not None and out.payload["new_program"] == "ew_prio"

    # Exact tie in both queue and wait -> keep ew_prio (no decision emitted)
    assert (
        engine.evaluate(
            make_window(sim_time=30, queue_ns=22, queue_ew=22, wait_ns=30, wait_ew=30)
        )
        is None
    )
    assert engine.get_state("s1_surge_adaptive_seed1", "J1").program == "ew_prio"


# ---------------------------------------------------------------------------
# 5. WindowAggregator tests
# ---------------------------------------------------------------------------


def test_window_aggregator_combines_four_approaches_immediately() -> None:
    cfg = DecisionConfig()
    agg = WindowAggregator(cfg, wall_clock=lambda: 100.0)

    assert agg.add(parse_metric_message(make_raw_metric(approach="N", queue_avg=10, wait_avg=20, last_ts_wall=1000.1, emitted_at=1002.1))) == []
    assert agg.add(parse_metric_message(make_raw_metric(approach="S", queue_avg=12, wait_avg=35, last_ts_wall=1000.4, emitted_at=1002.2))) == []
    assert agg.add(parse_metric_message(make_raw_metric(approach="E", queue_avg=4, wait_avg=10, last_ts_wall=1000.2, emitted_at=1002.0))) == []
    ready = agg.add(parse_metric_message(make_raw_metric(approach="W", queue_avg=6, wait_avg=15, last_ts_wall=1000.3, emitted_at=1002.5)))

    assert len(ready) == 1
    w = ready[0]
    assert w.queue_ns == pytest.approx(22.0)  # N(10) + S(12)
    assert w.queue_ew == pytest.approx(10.0)  # E(4) + W(6)
    assert w.wait_ns == pytest.approx(35.0)
    assert w.wait_ew == pytest.approx(15.0)
    assert w.wait == pytest.approx(35.0)
    assert w.window_last_ts == pytest.approx(1000.4)
    assert w.emitted_at == pytest.approx(1002.5)


def test_window_aggregator_flushes_older_window_on_newer_window_and_ignores_late() -> None:
    cfg = DecisionConfig()
    agg = WindowAggregator(cfg, wall_clock=lambda: 100.0)

    # Window 1 only gets N and S (e.g., E/W empty)
    assert agg.add(parse_metric_message(make_raw_metric(approach="N", window_end=1700000010000, queue_avg=9))) == []
    assert agg.add(parse_metric_message(make_raw_metric(approach="S", window_end=1700000010000, queue_avg=11))) == []

    # Window 2 arrives -> flushes Window 1 automatically
    ready = agg.add(parse_metric_message(make_raw_metric(approach="N", window_start=1700000010000, window_end=1700000020000, sim_time_end=20.0, queue_avg=5)))
    assert len(ready) == 1
    assert ready[0].queue_ns == pytest.approx(20.0)
    assert ready[0].queue_ew == pytest.approx(0.0)
    assert ready[0].approaches_present == frozenset({"N", "S"})

    # Late E metric for already-flushed Window 1 must be ignored
    assert agg.add(parse_metric_message(make_raw_metric(approach="E", window_end=1700000010000, queue_avg=99))) == []


def test_window_aggregator_timeout_flush() -> None:
    now = [100.0]
    cfg = DecisionConfig(window_flush_timeout_sec=2.5)
    agg = WindowAggregator(cfg, wall_clock=lambda: now[0])

    agg.add(parse_metric_message(make_raw_metric(approach="N", queue_avg=15)))
    assert agg.flush_expired() == []

    now[0] = 102.4
    assert agg.flush_expired() == []

    now[0] = 102.6
    flushed = agg.flush_expired()
    assert len(flushed) == 1
    assert flushed[0].queue_ns == pytest.approx(15.0)


def test_timestamp_parsing_iso_ms_and_sec() -> None:
    t_iso = parse_timestamp_to_epoch_sec("2026-12-06T12:00:10.000Z")
    t_ms = parse_timestamp_to_epoch_sec(int(t_iso * 1000))
    t_sec = parse_timestamp_to_epoch_sec(t_iso)
    assert t_iso == pytest.approx(t_ms)
    assert t_iso == pytest.approx(t_sec)


# ---------------------------------------------------------------------------
# 6. Config loader & validation
# ---------------------------------------------------------------------------


def test_load_config_yaml_and_env_override(tmp_path: Path) -> None:
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text(
        """
thresholds:
  q_high: 25
  q_high_exit: 15
  n_consec: 4
  min_hold_sec: 45
intersections:
  J1:
    approaches: ["N", "S", "E"]
""",
        encoding="utf-8",
    )

    cfg = load_config(
        env={"Q_HIGH": "30", "CONTROL_MODE": "fixed"},
        config_path=cfg_file,
    )
    assert cfg.q_high == 30.0  # ENV overrides YAML
    assert cfg.q_high_exit == 15.0  # from YAML
    assert cfg.n_consec == 4  # from YAML
    assert cfg.min_hold_sec == 45.0  # from YAML
    assert cfg.control_mode == "fixed"  # from ENV
    assert cfg.approaches_for("J1") == frozenset({"N", "S", "E"})
    assert cfg.approaches_for("J2") == frozenset({"N", "S", "E", "W"})


def test_config_validation_rejects_invalid_hysteresis() -> None:
    with pytest.raises(ValueError, match="Hysteresis"):
        DecisionConfig(q_high=20.0, q_high_exit=20.0)
    with pytest.raises(ValueError, match="CONTROL_MODE"):
        DecisionConfig(control_mode="invalid")


# ---------------------------------------------------------------------------
# 7. Lane weighting, cycle-scale smoothing, anti-flip-flop & run-scoped group.id
# ---------------------------------------------------------------------------


def test_window_aggregator_scales_by_approach_lane_counts() -> None:
    cfg = DecisionConfig(
        approach_lane_counts={"J2": {"N": 1, "S": 1, "E": 2, "W": 2}}
    )
    agg = WindowAggregator(cfg, wall_clock=lambda: 100.0)

    agg.add(parse_metric_message(make_raw_metric(tls_id="J2", approach="N", queue_avg=4.0)))
    agg.add(parse_metric_message(make_raw_metric(tls_id="J2", approach="S", queue_avg=3.0)))
    agg.add(parse_metric_message(make_raw_metric(tls_id="J2", approach="E", queue_avg=5.0)))
    ready = agg.add(parse_metric_message(make_raw_metric(tls_id="J2", approach="W", queue_avg=2.0)))

    assert len(ready) == 1
    assert ready[0].queue_ns == pytest.approx(7.0)  # 4*1 + 3*1
    assert ready[0].queue_ew == pytest.approx(14.0)  # 5*2 + 2*2


def test_smoothing_and_anti_flip_flop_prevent_phase_chasing() -> None:
    cfg = DecisionConfig(
        q_high=7.0,
        q_high_exit=4.0,
        q_low=2.5,
        wait_high=150.0,
        wait_high_exit=90.0,
        wait_low=40.0,
        n_consec=2,
        min_hold_sec=120.0,
        smoothing_windows=6,
        direction_ratio=1.3,
        flip_q_high=12.0,
        flip_ratio=1.8,
    )
    engine = DecisionEngine(cfg, clock=lambda: 1700006000.0)

    # Sustained EW surge enters ew_prio
    for t in (10, 20):
        out = engine.evaluate(make_window(sim_time=t, queue_ns=2.0, queue_ew=10.0, wait_ew=50.0))
    assert out is not None and out.payload["new_program"] == "ew_prio"

    # Moderate NS build-up during ew_prio red phase (below flip_q_high=12) must NOT flip to ns_prio
    for idx in range(15):
        t = 30 + idx * 10
        assert (
            engine.evaluate(make_window(sim_time=t, queue_ns=8.0, queue_ew=2.0, wait_ns=80.0))
            is None
        )
    assert engine.get_state("s1_surge_adaptive_seed1", "J1").program == "ew_prio"

    # Severe sustained NS overload (>= flip_q_high=12 and > 1.8x EW) DOES flip after min_hold_sec
    flipped = None
    for idx in range(8):
        t = 200 + idx * 10
        res = engine.evaluate(make_window(sim_time=t, queue_ns=18.0, queue_ew=1.0, wait_ns=120.0))
        if res is not None:
            flipped = res
    assert flipped is not None
    assert flipped.payload["old_program"] == "ew_prio"
    assert flipped.payload["new_program"] == "ns_prio"


def test_load_config_derives_run_scoped_group_id_and_lane_counts(tmp_path: Path) -> None:
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text(
        """
thresholds:
  q_high: 7.0
  q_high_exit: 4.0
  n_consec: 2
  min_hold_sec: 120
  smoothing_windows: 6
  direction_ratio: 1.3
  flip_q_high: 12.0
  flip_ratio: 1.8
junctions:
  J2:
    approaches:
      N: ["n0"]
      S: ["s0"]
      E: ["e0", "e1"]
      W: ["w0", "w1"]
""",
        encoding="utf-8",
    )
    cfg = load_config(env={"RUN_ID": "val_run_1"}, config_path=cfg_file)
    assert cfg.kafka_group_id == "decision-service-val_run_1"
    assert cfg.smoothing_windows == 6
    assert cfg.direction_ratio == pytest.approx(1.3)
    assert cfg.flip_q_high == pytest.approx(12.0)
    assert cfg.flip_ratio == pytest.approx(1.8)
    assert cfg.lane_count_for("J2", "E") == 2
    assert cfg.lane_count_for("J2", "N") == 1

    # Explicit KAFKA_GROUP_ID overrides RUN_ID derivation
    cfg2 = load_config(
        env={"RUN_ID": "val_run_1", "KAFKA_GROUP_ID": "custom-group"},
        config_path=cfg_file,
    )
    assert cfg2.kafka_group_id == "custom-group"
