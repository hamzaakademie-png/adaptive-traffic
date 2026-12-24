#!/usr/bin/env python3
"""
SAHTE / MOCK TEST VERISI URETICISI — GERCEK SUMO CIKTISI DEGILDIR.

analysis/compare.py betigini uctan uca test etmek icin 3 senaryo x 2 mod x 3 seed = 18 kosu
icin kucuk, gecerli SUMO XML formatinda tripinfo.xml, summary.xml ve queue.xml uretir.
"""

from __future__ import annotations

import random
from pathlib import Path


SCENARIOS = ["s0_normal", "s1_surge", "s2_closure"]
MODES = ["fixed", "adaptive"]
SEEDS = [1, 2, 3]

# Senaryo ve moda gore sentetik taban degerler (yalnizca test amacli)
# s0_normal: sabit ve adaptif neredeyse ayni (~%1-2 fark)
# s1_surge:  adaptif bekleme/kuyrukta belirgin iyilesme
# s2_closure: adaptif bozulma aninda kuyrugu daha iyi sinirlar
PROFILES = {
    ("s0_normal", "fixed"):    {"wait": 18.0, "dur": 95.0,  "loss": 22.0, "stops": 1.4, "arrived": 1180, "q_base": 25.0, "q_peak": 35.0},
    ("s0_normal", "adaptive"): {"wait": 17.6, "dur": 94.2,  "loss": 21.5, "stops": 1.38,"arrived": 1186, "q_base": 24.5, "q_peak": 34.0},
    ("s1_surge", "fixed"):     {"wait": 64.0, "dur": 168.0, "loss": 76.0, "stops": 3.8, "arrived": 1520, "q_base": 40.0, "q_peak": 185.0},
    ("s1_surge", "adaptive"):  {"wait": 43.5, "dur": 136.0, "loss": 52.0, "stops": 2.6, "arrived": 1690, "q_base": 38.0, "q_peak": 118.0},
    ("s2_closure", "fixed"):   {"wait": 82.0, "dur": 195.0, "loss": 96.0, "stops": 4.6, "arrived": 1240, "q_base": 48.0, "q_peak": 220.0},
    ("s2_closure", "adaptive"):{"wait": 58.0, "dur": 158.0, "loss": 68.0, "stops": 3.3, "arrived": 1390, "q_base": 45.0, "q_peak": 148.0},
}

MOCK_HEADER = '<?xml version="1.0" encoding="UTF-8"?>\n<!-- SAHTE / MOCK TEST VERISI - GERCEK SUMO CIKTISI DEGILDIR -->\n'


def write_mock_run(run_dir: Path, scenario: str, mode: str, seed: int) -> None:
    run_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(hash((scenario, mode, seed)) & 0xFFFFFFFF)
    p = PROFILES[(scenario, mode)]
    seed_factor = 1.0 + (seed - 2) * 0.035  # 3 seed arasi gercekci varyans

    # 1) tripinfo.xml (kucuk boyutlu: 20 ornek arac)
    trip_lines = [MOCK_HEADER, "<tripinfos>\n"]
    for i in range(20):
        w = max(0.0, p["wait"] * seed_factor * rng.uniform(0.85, 1.15))
        d = max(10.0, p["dur"] * seed_factor * rng.uniform(0.90, 1.10))
        tl = max(0.0, p["loss"] * seed_factor * rng.uniform(0.85, 1.15))
        wc = max(0, int(round(p["stops"] * seed_factor * rng.uniform(0.7, 1.3))))
        trip_lines.append(
            f'    <tripinfo id="mock_veh_{i}" depart="{i * 10:.2f}" arrival="{i * 10 + d:.2f}" '
            f'duration="{d:.2f}" waitingTime="{w:.2f}" waitingCount="{wc}" timeLoss="{tl:.2f}"/>\n'
        )
    trip_lines.append("</tripinfos>\n")
    (run_dir / "tripinfo.xml").write_text("".join(trip_lines), encoding="utf-8")

    # 2) summary.xml (0..3600 sn, 600 sn adimlarla)
    arrived_total = int(round(p["arrived"] * (2.0 - seed_factor) * rng.uniform(0.98, 1.02)))
    loaded_total = arrived_total + rng.randint(15, 45)
    sum_lines = [MOCK_HEADER, "<summary>\n"]
    for step_t in (0, 600, 1200, 1800, 2400, 3000, 3600):
        frac = step_t / 3600.0
        arr_t = int(round(arrived_total * frac))
        load_t = int(round(loaded_total * min(1.0, frac + 0.05))) if step_t > 0 else 0
        running_t = max(0, load_t - arr_t)
        sum_lines.append(
            f'    <step time="{step_t:.2f}" loaded="{load_t}" inserted="{load_t}" '
            f'running="{running_t}" waiting="0" ended="{arr_t}" arrived="{arr_t}"/>\n'
        )
    sum_lines.append("</summary>\n")
    (run_dir / "summary.xml").write_text("".join(sum_lines), encoding="utf-8")

    # 3) queue.xml (0..3600 sn, 180 sn adimlarla -> 21 zaman noktasi)
    q_lines = [MOCK_HEADER, "<queue-export>\n"]
    for step_t in range(0, 3601, 180):
        # s1_surge: 900-1800 sn arasinda tepe; s2_closure: 1200-2700 sn arasinda tepe
        if scenario == "s1_surge" and 900 <= step_t <= 1800:
            target_q = p["q_peak"]
        elif scenario == "s2_closure" and 1200 <= step_t <= 2700:
            target_q = p["q_peak"]
        else:
            target_q = p["q_base"]

        q_total = max(0.0, target_q * seed_factor * rng.uniform(0.90, 1.10))
        q_j1 = q_total * 0.35
        q_j2 = q_total * 0.45
        q_j3 = q_total * 0.20

        q_lines.append(f'    <data timestep="{step_t:.2f}">\n')
        q_lines.append("        <lanes>\n")
        q_lines.append(f'            <lane id="J1_N_0" queueing_time="{q_j1 * 0.4:.2f}" queueing_length="{q_j1:.2f}"/>\n')
        q_lines.append(f'            <lane id="J2_N_0" queueing_time="{q_j2 * 0.5:.2f}" queueing_length="{q_j2:.2f}"/>\n')
        q_lines.append(f'            <lane id="J3_E_0" queueing_time="{q_j3 * 0.3:.2f}" queueing_length="{q_j3:.2f}"/>\n')
        q_lines.append("        </lanes>\n")
        q_lines.append("    </data>\n")
    q_lines.append("</queue-export>\n")
    (run_dir / "queue.xml").write_text("".join(q_lines), encoding="utf-8")


def main() -> int:
    fixtures_root = Path(__file__).resolve().parent
    results_root = fixtures_root / "results"
    count = 0
    for sc in SCENARIOS:
        for mode in MODES:
            for seed in SEEDS:
                run_id = f"{sc}_{mode}_seed{seed}"
                write_mock_run(results_root / run_id, sc, mode, seed)
                count += 1
    print(f"[MOCK] {count} sahte kosu uretildi -> {results_root}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
