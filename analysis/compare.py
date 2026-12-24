#!/usr/bin/env python3
"""
YazLab2 - Adaptif Trafik Sinyal Kontrol Sistemi
Faz 7 Analiz ve Karsilastirma Betigi (analysis/compare.py)

SUMO XML ciktilari (tripinfo.xml, summary.xml, queue.xml) ve istege bagli
ClickHouse (HTTP 8123: traffic.metrics, traffic.decisions, traffic.raw)
verilerini okuyarak:
  - 3 seed uzerinden ortalama +/- std hesaplar,
  - Sabit zamanli (fixed) vs Adaptif (adaptive) % iyilesme degerlerini cikarir,
  - CSV ozet tablolarini ve matplotlib grafiklerini results/ altina uretir.

ClickHouse erisilemezse veya --no-clickhouse verilirse yalnizca XML ile calisir.
"""

from __future__ import annotations

import argparse
import base64
import json
import math
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import matplotlib

matplotlib.use("Agg")  # Headless ortamlarda (Docker/CI/terminal) guvenli cizim
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd


DEFAULT_SCENARIOS = ["s0_normal", "s1_surge", "s2_closure"]
DEFAULT_MODES = ["fixed", "adaptive"]
DEFAULT_SEEDS = [1, 2, 3]

SCENARIO_LABELS = {
    "s0_normal": "S0 Normal",
    "s1_surge": "S1 Ani Talep",
    "s2_closure": "S2 Bozulma",
}

MODE_LABELS = {
    "fixed": "Sabit Zamanli",
    "adaptive": "Adaptif",
}

MODE_COLORS = {
    "fixed": "#4C72B0",
    "adaptive": "#DD8452",
}


@dataclass(frozen=True)
class MetricSpec:
    column: str
    label: str
    unit: str
    lower_is_better: bool
    source: str  # "xml" | "clickhouse"


TRAFFIC_METRICS: List[MetricSpec] = [
    MetricSpec("waiting_time_mean", "Ort. Bekleme Suresi", "sn/arac", True, "xml"),
    MetricSpec("duration_mean", "Ort. Seyahat Suresi", "sn/arac", True, "xml"),
    MetricSpec("time_loss_mean", "Ort. Zaman Kaybi (timeLoss)", "sn/arac", True, "xml"),
    MetricSpec("waiting_count_mean", "Ort. Durus Sayisi", "durus/arac", True, "xml"),
    MetricSpec("throughput_veh_per_hour", "Throughput", "arac/saat", False, "xml"),
    MetricSpec("queue_xml_mean", "Ort. Kuyruk Uzunlugu (XML)", "m", True, "xml"),
    MetricSpec("queue_xml_max", "Maks. Kuyruk Uzunlugu (XML)", "m", True, "xml"),
    MetricSpec("ch_queue_avg", "Ort. Kuyruk (ClickHouse)", "arac", True, "clickhouse"),
    MetricSpec("ch_queue_max", "Maks. Kuyruk (ClickHouse)", "arac", True, "clickhouse"),
    MetricSpec("ch_speed_avg", "Ort. Hiz (ClickHouse)", "m/sn", False, "clickhouse"),
]


# ---------------------------------------------------------------------------
# SUMO XML Okuyuculari
# ---------------------------------------------------------------------------


def parse_tripinfo_xml(path: Path) -> Dict[str, float]:
    """tripinfo.xml dosyasindan arac basina ortalama metrikleri cikarir."""
    if not path.is_file():
        return {}

    waiting_times: List[float] = []
    durations: List[float] = []
    time_losses: List[float] = []
    waiting_counts: List[float] = []

    try:
        for _event, elem in ET.iterparse(path, events=("end",)):
            if elem.tag == "tripinfo":
                if "waitingTime" in elem.attrib:
                    waiting_times.append(float(elem.attrib["waitingTime"]))
                if "duration" in elem.attrib:
                    durations.append(float(elem.attrib["duration"]))
                if "timeLoss" in elem.attrib:
                    time_losses.append(float(elem.attrib["timeLoss"]))
                if "waitingCount" in elem.attrib:
                    waiting_counts.append(float(elem.attrib["waitingCount"]))
                elem.clear()
    except ET.ParseError as exc:
        print(f"[UYARI] tripinfo.xml ayristirilamadi ({path}): {exc}", file=sys.stderr)
        return {}

    if not durations and not waiting_times:
        return {}

    return {
        "trip_count": float(len(durations) or len(waiting_times)),
        "waiting_time_mean": float(np.mean(waiting_times)) if waiting_times else math.nan,
        "duration_mean": float(np.mean(durations)) if durations else math.nan,
        "time_loss_mean": float(np.mean(time_losses)) if time_losses else math.nan,
        "waiting_count_mean": float(np.mean(waiting_counts)) if waiting_counts else math.nan,
    }


def parse_summary_xml(path: Path, default_duration_sec: float = 3600.0) -> Dict[str, float]:
    """summary.xml dosyasinin son adimindan arrived ve saatlik throughput hesaplar."""
    if not path.is_file():
        return {}

    last_time: Optional[float] = None
    last_arrived: Optional[float] = None
    last_loaded: Optional[float] = None

    try:
        for _event, elem in ET.iterparse(path, events=("end",)):
            if elem.tag == "step":
                if "time" in elem.attrib:
                    last_time = float(elem.attrib["time"])
                if "arrived" in elem.attrib:
                    last_arrived = float(elem.attrib["arrived"])
                if "loaded" in elem.attrib:
                    last_loaded = float(elem.attrib["loaded"])
                elem.clear()
    except ET.ParseError as exc:
        print(f"[UYARI] summary.xml ayristirilamadi ({path}): {exc}", file=sys.stderr)
        return {}

    if last_arrived is None:
        return {}

    effective_duration = last_time if (last_time is not None and last_time > 0) else default_duration_sec
    throughput_vph = last_arrived * (3600.0 / effective_duration) if effective_duration > 0 else last_arrived

    return {
        "arrived": last_arrived,
        "loaded": last_loaded if last_loaded is not None else math.nan,
        "sim_end_time": effective_duration,
        "throughput_veh_per_hour": float(throughput_vph),
    }


def parse_queue_xml(path: Path) -> Tuple[Dict[str, float], pd.DataFrame]:
    """
    queue.xml dosyasindan zaman adimi basina toplam kuyruk uzunlugunu (m) cikarir.
    Donus: (ozet metrik sozlugu, DataFrame[timestep, queue_length_m])
    """
    empty_ts = pd.DataFrame(columns=["timestep", "queue_length_m"])
    if not path.is_file():
        return {}, empty_ts

    timesteps: List[float] = []
    totals: List[float] = []

    try:
        for _event, elem in ET.iterparse(path, events=("end",)):
            if elem.tag == "data":
                ts = float(elem.attrib.get("timestep", "0"))
                total_q = 0.0
                lanes_elem = elem.find("lanes")
                if lanes_elem is not None:
                    for lane in lanes_elem.findall("lane"):
                        q_val = lane.attrib.get("queueing_length")
                        if q_val is not None:
                            total_q += float(q_val)
                timesteps.append(ts)
                totals.append(total_q)
                elem.clear()
    except ET.ParseError as exc:
        print(f"[UYARI] queue.xml ayristirilamadi ({path}): {exc}", file=sys.stderr)
        return {}, empty_ts

    if not timesteps:
        return {}, empty_ts

    ts_df = pd.DataFrame({"timestep": timesteps, "queue_length_m": totals})
    metrics = {
        "queue_xml_mean": float(np.mean(totals)),
        "queue_xml_max": float(np.max(totals)),
    }
    return metrics, ts_df


# ---------------------------------------------------------------------------
# ClickHouse HTTP Istemcisi (Istege Bagli)
# ---------------------------------------------------------------------------


class ClickHouseClient:
    """Standart kutuphane (urllib) ile ClickHouse HTTP 8123 sorgu istemcisi."""

    def __init__(
        self,
        base_url: str,
        database: str = "traffic",
        user: Optional[str] = None,
        password: Optional[str] = None,
        timeout: float = 3.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.database = database
        self.user = user
        self.password = password
        self.timeout = timeout

    def _build_headers(self) -> Dict[str, str]:
        headers: Dict[str, str] = {}
        if self.user:
            token = f"{self.user}:{self.password or ''}".encode("utf-8")
            headers["Authorization"] = "Basic " + base64.b64encode(token).decode("ascii")
        return headers

    def ping(self) -> bool:
        req = urllib.request.Request(f"{self.base_url}/ping", headers=self._build_headers())
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.status == 200
        except (urllib.error.URLError, TimeoutError, OSError):
            return False

    def query_json_rows(self, sql: str) -> List[Dict[str, Any]]:
        query = f"{sql.strip().rstrip(';')} FORMAT JSONEachRow"
        params = urllib.parse.urlencode({"database": self.database})
        url = f"{self.base_url}/?{params}"
        req = urllib.request.Request(
            url,
            data=query.encode("utf-8"),
            headers=self._build_headers(),
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=self.timeout * 3) as resp:
            body = resp.read().decode("utf-8")
        rows: List[Dict[str, Any]] = []
        for line in body.splitlines():
            line = line.strip()
            if line:
                rows.append(json.loads(line))
        return rows

    def table_columns(self, table: str) -> List[str]:
        try:
            rows = self.query_json_rows(f"DESCRIBE TABLE `{self.database}`.`{table}`")
            return [str(r["name"]) for r in rows if "name" in r]
        except Exception:
            return []


def _sql_quote(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def fetch_clickhouse_run_metrics(
    ch: ClickHouseClient,
    run_ids: List[str],
) -> Tuple[Dict[str, Dict[str, float]], Dict[str, pd.DataFrame]]:
    """
    ClickHouse'tan traffic.metrics, traffic.decisions ve traffic.raw verilerini ceker.
    Tablo eksikse veya sorgu hata verirse uyari yazip bos sonuc dondurur.
    """
    per_run: Dict[str, Dict[str, float]] = {rid: {} for rid in run_ids}
    ch_queue_ts: Dict[str, pd.DataFrame] = {}

    if not run_ids:
        return per_run, ch_queue_ts

    in_clause = ", ".join(_sql_quote(rid) for rid in run_ids)

    # 1) traffic.metrics -> speed_avg, queue_avg, queue_max
    metrics_cols = ch.table_columns("metrics")
    if metrics_cols:
        try:
            rows = ch.query_json_rows(
                f"""
                SELECT
                    run_id,
                    avg(speed_avg) AS ch_speed_avg,
                    avg(queue_avg) AS ch_queue_avg,
                    max(queue_max) AS ch_queue_max
                FROM `{ch.database}`.`metrics`
                WHERE run_id IN ({in_clause})
                GROUP BY run_id
                """
            )
            for r in rows:
                rid = str(r["run_id"])
                if rid in per_run:
                    per_run[rid]["ch_speed_avg"] = float(r["ch_speed_avg"])
                    per_run[rid]["ch_queue_avg"] = float(r["ch_queue_avg"])
                    per_run[rid]["ch_queue_max"] = float(r["ch_queue_max"])
        except Exception as exc:
            print(f"[UYARI] ClickHouse metrics sorgusu basarisiz: {exc}", file=sys.stderr)

        # Zaman serisi (sim_time_end varsa ona gore, yoksa window_start goreceli sn)
        if "queue_avg" in metrics_cols and ("sim_time_end" in metrics_cols or "window_start" in metrics_cols):
            time_expr = (
                "sim_time_end"
                if "sim_time_end" in metrics_cols
                else "toFloat64(toUnixTimestamp64Milli(window_start)) / 1000.0"
            )
            try:
                ts_rows = ch.query_json_rows(
                    f"""
                    SELECT
                        run_id,
                        {time_expr} AS timestep,
                        avg(queue_avg) AS queue_avg
                    FROM `{ch.database}`.`metrics`
                    WHERE run_id IN ({in_clause})
                    GROUP BY run_id, timestep
                    ORDER BY run_id, timestep
                    """
                )
                if ts_rows:
                    ts_all = pd.DataFrame(ts_rows)
                    for rid, grp in ts_all.groupby("run_id"):
                        g = grp[["timestep", "queue_avg"]].sort_values("timestep").copy()
                        if "sim_time_end" not in metrics_cols and not g.empty:
                            g["timestep"] = g["timestep"] - g["timestep"].iloc[0]
                        ch_queue_ts[str(rid)] = g
            except Exception as exc:
                print(f"[UYARI] ClickHouse metrics zaman serisi okunamadi: {exc}", file=sys.stderr)

    # 2) traffic.decisions -> end_to_end, spark, decision, apply gecikmeleri (ort/medyan/p95)
    dec_cols = ch.table_columns("decisions")
    if dec_cols and {"run_id", "window_last_ts", "decided_at", "applied_at"}.issubset(set(dec_cols)):
        has_emitted = "emitted_at" in dec_cols
        has_applied_flag = "applied" in dec_cols
        applied_filter = "AND applied = 1" if has_applied_flag else ""
        extra_select = ""
        if has_emitted:
            extra_select = """,
                    avg(emitted_at - window_last_ts) AS spark_lat_mean,
                    quantile(0.5)(emitted_at - window_last_ts) AS spark_lat_median,
                    quantile(0.95)(emitted_at - window_last_ts) AS spark_lat_p95,
                    avg(decided_at - emitted_at) AS decision_lat_mean,
                    quantile(0.5)(decided_at - emitted_at) AS decision_lat_median,
                    quantile(0.95)(decided_at - emitted_at) AS decision_lat_p95
            """
        try:
            rows = ch.query_json_rows(
                f"""
                SELECT
                    run_id,
                    count() AS decision_count,
                    avg(applied_at - window_last_ts) AS e2e_lat_mean,
                    quantile(0.5)(applied_at - window_last_ts) AS e2e_lat_median,
                    quantile(0.95)(applied_at - window_last_ts) AS e2e_lat_p95,
                    avg(applied_at - decided_at) AS apply_lat_mean,
                    quantile(0.5)(applied_at - decided_at) AS apply_lat_median,
                    quantile(0.95)(applied_at - decided_at) AS apply_lat_p95
                    {extra_select}
                FROM `{ch.database}`.`decisions`
                WHERE run_id IN ({in_clause})
                  AND applied_at > 0
                  AND window_last_ts > 0
                  {applied_filter}
                GROUP BY run_id
                """
            )
            for r in rows:
                rid = str(r["run_id"])
                if rid in per_run:
                    for key, val in r.items():
                        if key != "run_id" and val is not None:
                            per_run[rid][key] = float(val)
        except Exception as exc:
            print(f"[UYARI] ClickHouse decisions sorgusu basarisiz: {exc}", file=sys.stderr)

    # 3) traffic.raw -> kayit/sn ve akis surekliligi
    raw_cols = ch.table_columns("raw")
    if raw_cols and {"run_id", "ts_wall"}.issubset(set(raw_cols)):
        try:
            rows = ch.query_json_rows(
                f"""
                SELECT
                    run_id,
                    sum(sec_count) AS raw_total_records,
                    count() AS raw_active_seconds,
                    avg(sec_count) AS raw_records_per_sec,
                    (max(wall_sec) - min(wall_sec) + 1) - count() AS raw_gap_seconds
                FROM (
                    SELECT
                        run_id,
                        toInt64(floor(ts_wall)) AS wall_sec,
                        count() AS sec_count
                    FROM `{ch.database}`.`raw`
                    WHERE run_id IN ({in_clause}) AND ts_wall > 0
                    GROUP BY run_id, wall_sec
                )
                GROUP BY run_id
                """
            )
            for r in rows:
                rid = str(r["run_id"])
                if rid in per_run:
                    for key in ("raw_total_records", "raw_active_seconds", "raw_records_per_sec", "raw_gap_seconds"):
                        if key in r and r[key] is not None:
                            per_run[rid][key] = float(r[key])
        except Exception as exc:
            print(f"[UYARI] ClickHouse raw sorgusu basarisiz: {exc}", file=sys.stderr)

    return per_run, ch_queue_ts


# ---------------------------------------------------------------------------
# Toplulastirma ve % Iyilesme
# ---------------------------------------------------------------------------


def compute_improvement_pct(fixed_val: float, adaptive_val: float, lower_is_better: bool) -> float:
    """
    Iyilesme yuzdesi:
      - Dusuk iyi (bekleme, kuyruk, sure, durus): (sabit - adaptif) / sabit * 100
      - Yuksek iyi (throughput, hiz):            (adaptif - sabit) / sabit * 100
    """
    if math.isnan(fixed_val) or math.isnan(adaptive_val) or fixed_val == 0:
        return math.nan
    if lower_is_better:
        return (fixed_val - adaptive_val) / fixed_val * 100.0
    return (adaptive_val - fixed_val) / fixed_val * 100.0


def build_summary_tables(
    runs_df: pd.DataFrame,
    scenarios: List[str],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    1) summary_by_scenario_mode: her (scenario, mode) icin 3 seed ortalama ve std
    2) comparison_summary: fixed vs adaptive ortalama +/- std ve % iyilesme
    3) system_metrics: ClickHouse gecikme ve kayit/sn ozeti (veri varsa)
    """
    present_metrics = [
        spec for spec in TRAFFIC_METRICS if spec.column in runs_df.columns and runs_df[spec.column].notna().any()
    ]

    # 1) Senaryo x Mod ozeti
    sm_rows: List[Dict[str, Any]] = []
    for sc in scenarios:
        for mode in DEFAULT_MODES:
            sub = runs_df[(runs_df["scenario"] == sc) & (runs_df["mode"] == mode)]
            if sub.empty:
                continue
            row: Dict[str, Any] = {
                "scenario": sc,
                "mode": mode,
                "n_seeds": int(len(sub)),
            }
            for spec in present_metrics:
                vals = sub[spec.column].dropna()
                row[f"{spec.column}_mean"] = float(vals.mean()) if not vals.empty else math.nan
                row[f"{spec.column}_std"] = float(vals.std(ddof=1)) if len(vals) > 1 else (0.0 if len(vals) == 1 else math.nan)
            sm_rows.append(row)
    summary_mode_df = pd.DataFrame(sm_rows)

    # 2) Sabit vs Adaptif karsilastirma + % iyilesme
    comp_rows: List[Dict[str, Any]] = []
    for sc in scenarios:
        fixed_sub = runs_df[(runs_df["scenario"] == sc) & (runs_df["mode"] == "fixed")]
        adapt_sub = runs_df[(runs_df["scenario"] == sc) & (runs_df["mode"] == "adaptive")]
        for spec in present_metrics:
            f_vals = fixed_sub[spec.column].dropna() if spec.column in fixed_sub else pd.Series(dtype=float)
            a_vals = adapt_sub[spec.column].dropna() if spec.column in adapt_sub else pd.Series(dtype=float)
            if f_vals.empty and a_vals.empty:
                continue
            f_mean = float(f_vals.mean()) if not f_vals.empty else math.nan
            f_std = float(f_vals.std(ddof=1)) if len(f_vals) > 1 else (0.0 if len(f_vals) == 1 else math.nan)
            a_mean = float(a_vals.mean()) if not a_vals.empty else math.nan
            a_std = float(a_vals.std(ddof=1)) if len(a_vals) > 1 else (0.0 if len(a_vals) == 1 else math.nan)
            imp = compute_improvement_pct(f_mean, a_mean, spec.lower_is_better)

            comp_rows.append(
                {
                    "scenario": sc,
                    "scenario_label": SCENARIO_LABELS.get(sc, sc),
                    "metric": spec.column,
                    "metric_label": spec.label,
                    "unit": spec.unit,
                    "direction": "lower_is_better" if spec.lower_is_better else "higher_is_better",
                    "fixed_mean": round(f_mean, 4) if not math.isnan(f_mean) else math.nan,
                    "fixed_std": round(f_std, 4) if not math.isnan(f_std) else math.nan,
                    "fixed_mean_std": f"{f_mean:.2f} ± {f_std:.2f}" if not math.isnan(f_mean) else "",
                    "adaptive_mean": round(a_mean, 4) if not math.isnan(a_mean) else math.nan,
                    "adaptive_std": round(a_std, 4) if not math.isnan(a_std) else math.nan,
                    "adaptive_mean_std": f"{a_mean:.2f} ± {a_std:.2f}" if not math.isnan(a_mean) else "",
                    "improvement_pct": round(imp, 2) if not math.isnan(imp) else math.nan,
                }
            )
    comparison_df = pd.DataFrame(comp_rows)

    # 3) Sistem metrikleri (ClickHouse)
    sys_cols = [
        "decision_count",
        "e2e_lat_mean",
        "e2e_lat_median",
        "e2e_lat_p95",
        "spark_lat_mean",
        "spark_lat_median",
        "spark_lat_p95",
        "decision_lat_mean",
        "decision_lat_median",
        "decision_lat_p95",
        "apply_lat_mean",
        "apply_lat_median",
        "apply_lat_p95",
        "raw_records_per_sec",
        "raw_total_records",
        "raw_gap_seconds",
    ]
    present_sys = [c for c in sys_cols if c in runs_df.columns and runs_df[c].notna().any()]
    sys_rows: List[Dict[str, Any]] = []
    if present_sys:
        for sc in scenarios:
            for mode in DEFAULT_MODES:
                sub = runs_df[(runs_df["scenario"] == sc) & (runs_df["mode"] == mode)]
                if sub.empty:
                    continue
                row = {"scenario": sc, "mode": mode, "n_seeds": int(len(sub))}
                for col in present_sys:
                    vals = sub[col].dropna()
                    row[f"{col}_mean"] = round(float(vals.mean()), 4) if not vals.empty else math.nan
                    row[f"{col}_std"] = (
                        round(float(vals.std(ddof=1)), 4)
                        if len(vals) > 1
                        else (0.0 if len(vals) == 1 else math.nan)
                    )
                sys_rows.append(row)
    system_df = pd.DataFrame(sys_rows)

    return summary_mode_df, comparison_df, system_df


# ---------------------------------------------------------------------------
# Matplotlib Grafikleri
# ---------------------------------------------------------------------------


def _plot_grouped_bar_on_ax(
    ax: plt.Axes,
    comp_df: pd.DataFrame,
    metric_col: str,
    title: str,
    ylabel: str,
    scenarios: List[str],
) -> bool:
    sub = comp_df[comp_df["metric"] == metric_col]
    if sub.empty:
        return False

    x = np.arange(len(scenarios))
    width = 0.35

    f_means, f_stds, a_means, a_stds, imps = [], [], [], [], []
    for sc in scenarios:
        row = sub[sub["scenario"] == sc]
        if row.empty:
            f_means.append(0.0)
            f_stds.append(0.0)
            a_means.append(0.0)
            a_stds.append(0.0)
            imps.append(math.nan)
        else:
            r = row.iloc[0]
            f_means.append(0.0 if pd.isna(r["fixed_mean"]) else float(r["fixed_mean"]))
            f_stds.append(0.0 if pd.isna(r["fixed_std"]) else float(r["fixed_std"]))
            a_means.append(0.0 if pd.isna(r["adaptive_mean"]) else float(r["adaptive_mean"]))
            a_stds.append(0.0 if pd.isna(r["adaptive_std"]) else float(r["adaptive_std"]))
            imps.append(float(r["improvement_pct"]) if pd.notna(r["improvement_pct"]) else math.nan)

    bars_f = ax.bar(
        x - width / 2,
        f_means,
        width,
        yerr=f_stds,
        capsize=4,
        label=MODE_LABELS["fixed"],
        color=MODE_COLORS["fixed"],
        alpha=0.9,
    )
    bars_a = ax.bar(
        x + width / 2,
        a_means,
        width,
        yerr=a_stds,
        capsize=4,
        label=MODE_LABELS["adaptive"],
        color=MODE_COLORS["adaptive"],
        alpha=0.9,
    )

    max_height = max([m + s for m, s in zip(f_means + a_means, f_stds + a_stds)] or [1.0])
    for i, imp in enumerate(imps):
        if not math.isnan(imp):
            top = max(f_means[i] + f_stds[i], a_means[i] + a_stds[i])
            sign = "+" if imp >= 0 else ""
            color = "#1b7837" if imp >= 0 else "#b2182b"
            ax.text(
                x[i],
                top + max_height * 0.03,
                f"{sign}{imp:.1f}%",
                ha="center",
                va="bottom",
                fontsize=9,
                fontweight="bold",
                color=color,
            )

    ax.set_title(title, fontsize=11, fontweight="bold")
    ax.set_ylabel(ylabel, fontsize=9)
    ax.set_xticks(x)
    ax.set_xticklabels([SCENARIO_LABELS.get(sc, sc) for sc in scenarios], fontsize=9)
    ax.set_ylim(0, max_height * 1.18 if max_height > 0 else 1.0)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend(fontsize=8)
    _ = (bars_f, bars_a)
    return True


def generate_bar_charts(
    comp_df: pd.DataFrame,
    scenarios: List[str],
    output_dir: Path,
) -> List[Path]:
    saved: List[Path] = []
    if comp_df.empty:
        return saved

    single_specs = [
        ("waiting_time_mean", "Senaryo Bazli Ortalama Bekleme Suresi", "Bekleme Suresi (sn/arac)", "bar_waiting_time.png"),
        ("duration_mean", "Senaryo Bazli Ortalama Seyahat Suresi", "Seyahat Suresi (sn/arac)", "bar_duration.png"),
        ("throughput_veh_per_hour", "Senaryo Bazli Throughput", "Tamamlanan Arac (arac/saat)", "bar_throughput.png"),
    ]
    for col, title, ylabel, fname in single_specs:
        fig, ax = plt.subplots(figsize=(7.5, 4.5))
        if _plot_grouped_bar_on_ax(ax, comp_df, col, title, ylabel, scenarios):
            fig.tight_layout()
            out_path = output_dir / fname
            fig.savefig(out_path, dpi=150)
            saved.append(out_path)
        plt.close(fig)

    # 2x2 ozet grafik
    overview_specs = [
        ("waiting_time_mean", "Ort. Bekleme Suresi", "sn/arac"),
        ("duration_mean", "Ort. Seyahat Suresi", "sn/arac"),
        ("waiting_count_mean", "Ort. Durus Sayisi", "durus/arac"),
        ("throughput_veh_per_hour", "Throughput", "arac/saat"),
    ]
    fig, axes = plt.subplots(2, 2, figsize=(12, 8))
    plotted_any = False
    for ax, (col, title, ylabel) in zip(axes.flat, overview_specs):
        if _plot_grouped_bar_on_ax(ax, comp_df, col, title, ylabel, scenarios):
            plotted_any = True
        else:
            ax.set_visible(False)
    if plotted_any:
        fig.suptitle("Sabit Zamanli vs Adaptif Kontrol — Senaryo Karsilastirmasi (3 Seed Ort. ± Std)", fontsize=13, fontweight="bold")
        fig.tight_layout(rect=(0, 0, 1, 0.96))
        out_path = output_dir / "bar_overview.png"
        fig.savefig(out_path, dpi=150)
        saved.append(out_path)
    plt.close(fig)

    return saved


def generate_queue_timeseries_chart(
    queue_ts_by_run: Dict[str, pd.DataFrame],
    scenarios: List[str],
    seeds: List[int],
    output_dir: Path,
    value_col: str = "queue_length_m",
    ylabel: str = "Toplam Kuyruk Uzunlugu (m)",
    filename: str = "queue_timeseries.png",
) -> Optional[Path]:
    """Her senaryo icin 3 seed ortalamasi ve +/- 1 std bandiyla kuyruk zaman serisi cizer."""
    if not queue_ts_by_run:
        return None

    fig, axes = plt.subplots(len(scenarios), 1, figsize=(11, 3.6 * len(scenarios)), sharex=False)
    if len(scenarios) == 1:
        axes = [axes]

    plotted_any = False
    for ax, sc in zip(axes, scenarios):
        has_sc_data = False
        for mode in DEFAULT_MODES:
            frames: List[pd.DataFrame] = []
            for seed in seeds:
                rid = f"{sc}_{mode}_seed{seed}"
                df = queue_ts_by_run.get(rid)
                if df is not None and not df.empty and value_col in df.columns:
                    frames.append(df[["timestep", value_col]].rename(columns={value_col: f"s{seed}"}))
            if not frames:
                continue

            merged = frames[0]
            for f in frames[1:]:
                merged = pd.merge(merged, f, on="timestep", how="outer")
            merged = merged.sort_values("timestep")
            val_cols = [c for c in merged.columns if c != "timestep"]
            mean_series = merged[val_cols].mean(axis=1)
            std_series = merged[val_cols].std(axis=1, ddof=1).fillna(0.0) if len(val_cols) > 1 else pd.Series(0.0, index=merged.index)

            ax.plot(
                merged["timestep"],
                mean_series,
                label=f"{MODE_LABELS[mode]} (ort.)",
                color=MODE_COLORS[mode],
                linewidth=1.8,
            )
            if len(val_cols) > 1:
                ax.fill_between(
                    merged["timestep"],
                    (mean_series - std_series).clip(lower=0),
                    mean_series + std_series,
                    color=MODE_COLORS[mode],
                    alpha=0.18,
                )
            has_sc_data = True
            plotted_any = True

        ax.set_title(f"{SCENARIO_LABELS.get(sc, sc)} — Kuyruk Zaman Serisi", fontsize=11, fontweight="bold")
        ax.set_xlabel("Simulasyon Zamani (sn)", fontsize=9)
        ax.set_ylabel(ylabel, fontsize=9)
        ax.grid(True, linestyle="--", alpha=0.4)
        if has_sc_data:
            ax.legend(fontsize=8, loc="upper right")
        else:
            ax.text(0.5, 0.5, "Veri yok", ha="center", va="center", transform=ax.transAxes)

    if not plotted_any:
        plt.close(fig)
        return None

    fig.suptitle("Kuyruk Uzunlugu Zaman Serisi (Sabit vs Adaptif, 3 Seed Ort. ± Std)", fontsize=13, fontweight="bold")
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    out_path = output_dir / filename
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


def generate_system_latency_chart(system_df: pd.DataFrame, output_dir: Path) -> Optional[Path]:
    """ClickHouse decisions gecikmeleri (ort / medyan / p95) varsa grafik uretir."""
    needed = {"e2e_lat_mean_mean", "e2e_lat_median_mean", "e2e_lat_p95_mean"}
    if system_df.empty or not needed.issubset(set(system_df.columns)):
        return None

    labels = [f"{SCENARIO_LABELS.get(r['scenario'], r['scenario'])}\n({MODE_LABELS.get(r['mode'], r['mode'])})" for _, r in system_df.iterrows()]
    x = np.arange(len(labels))
    w = 0.25

    fig, ax = plt.subplots(figsize=(10, 4.8))
    ax.bar(x - w, system_df["e2e_lat_mean_mean"], w, label="Ortalama", color="#4C72B0")
    ax.bar(x, system_df["e2e_lat_median_mean"], w, label="Medyan (p50)", color="#55A868")
    ax.bar(x + w, system_df["e2e_lat_p95_mean"], w, label="p95", color="#C44E52")
    ax.set_title("Uctan Uca Sistem Gecikmesi (applied_at - window_last_ts)", fontsize=12, fontweight="bold")
    ax.set_ylabel("Gecikme (sn)", fontsize=10)
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=8)
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend()
    fig.tight_layout()

    out_path = output_dir / "system_latency.png"
    fig.savefig(out_path, dpi=150)
    plt.close(fig)
    return out_path


# ---------------------------------------------------------------------------
# Ana Akis
# ---------------------------------------------------------------------------


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SUMO XML + istege bagli ClickHouse sonuclarini analiz eder ve grafik uretir."
    )
    parser.add_argument("--results-dir", type=Path, default=Path("results"), help="Kosu klasorlerinin bulundugu dizin (varsayilan: results)")
    parser.add_argument("--output-dir", type=Path, default=None, help="CSV ve PNG cikti dizini (varsayilan: --results-dir)")
    parser.add_argument("--clickhouse-url", default=os.environ.get("CLICKHOUSE_URL", "http://localhost:8123"), help="ClickHouse HTTP adresi")
    parser.add_argument("--clickhouse-db", default=os.environ.get("CLICKHOUSE_DB", "traffic"), help="ClickHouse veritabani adi")
    parser.add_argument("--clickhouse-user", default=os.environ.get("CLICKHOUSE_USER"), help="ClickHouse kullanici adi (istege bagli)")
    parser.add_argument("--clickhouse-password", default=os.environ.get("CLICKHOUSE_PASSWORD"), help="ClickHouse parolasi (istege bagli)")
    parser.add_argument("--no-clickhouse", action="store_true", help="ClickHouse sorgularini tamamen atla")
    parser.add_argument("--scenarios", default=",".join(DEFAULT_SCENARIOS), help="Virgulle ayrilmis senaryo listesi")
    parser.add_argument("--seeds", default=",".join(str(s) for s in DEFAULT_SEEDS), help="Virgulle ayrilmis seed listesi")
    parser.add_argument("--sim-duration", type=float, default=3600.0, help="Varsayilan simulasyon suresi (sn)")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    results_dir: Path = args.results_dir
    output_dir: Path = args.output_dir or results_dir
    output_dir.mkdir(parents=True, exist_ok=True)

    scenarios = [s.strip() for s in args.scenarios.split(",") if s.strip()]
    seeds = [int(s.strip()) for s in args.seeds.split(",") if s.strip()]

    expected_runs: List[Tuple[str, str, int, str]] = [
        (sc, mode, seed, f"{sc}_{mode}_seed{seed}")
        for sc in scenarios
        for mode in DEFAULT_MODES
        for seed in seeds
    ]

    # 1) SUMO XML verilerini oku
    run_records: List[Dict[str, Any]] = []
    queue_ts_xml: Dict[str, pd.DataFrame] = {}
    found_run_ids: List[str] = []

    for sc, mode, seed, run_id in expected_runs:
        run_dir = results_dir / run_id
        trip_m = parse_tripinfo_xml(run_dir / "tripinfo.xml")
        sum_m = parse_summary_xml(run_dir / "summary.xml", default_duration_sec=args.sim_duration)
        queue_m, q_ts = parse_queue_xml(run_dir / "queue.xml")

        if not trip_m and not sum_m and not queue_m:
            print(f"[BILGI] Kosu klasoru/XML bulunamadi, atlaniyor: {run_dir}")
            continue

        found_run_ids.append(run_id)
        if not q_ts.empty:
            queue_ts_xml[run_id] = q_ts

        rec: Dict[str, Any] = {
            "run_id": run_id,
            "scenario": sc,
            "mode": mode,
            "seed": seed,
        }
        rec.update(trip_m)
        rec.update(sum_m)
        rec.update(queue_m)
        run_records.append(rec)

    if not run_records:
        print(f"[HATA] {results_dir} altinda hicbir gecerli SUMO XML sonucu bulunamadi.", file=sys.stderr)
        return 1

    # 2) Istege bagli ClickHouse verilerini ekle
    ch_queue_ts: Dict[str, pd.DataFrame] = {}
    if not args.no_clickhouse:
        ch = ClickHouseClient(
            base_url=args.clickhouse_url,
            database=args.clickhouse_db,
            user=args.clickhouse_user,
            password=args.clickhouse_password,
        )
        if ch.ping():
            print(f"[BILGI] ClickHouse baglantisi aktif ({args.clickhouse_url}, db={args.clickhouse_db}).")
            ch_metrics, ch_queue_ts = fetch_clickhouse_run_metrics(ch, found_run_ids)
            for rec in run_records:
                rec.update(ch_metrics.get(rec["run_id"], {}))
        else:
            print(f"[BILGI] ClickHouse erisilemiyor ({args.clickhouse_url}); yalnizca SUMO XML ile devam ediliyor.")
    else:
        print("[BILGI] --no-clickhouse secildi; yalnizca SUMO XML ile devam ediliyor.")

    runs_df = pd.DataFrame(run_records)
    summary_mode_df, comparison_df, system_df = build_summary_tables(runs_df, scenarios)

    # 3) CSV ciktilari
    runs_csv = output_dir / "runs_metrics.csv"
    summary_csv = output_dir / "summary_by_scenario_mode.csv"
    comparison_csv = output_dir / "comparison_summary.csv"

    runs_df.to_csv(runs_csv, index=False)
    summary_mode_df.to_csv(summary_csv, index=False)
    comparison_df.to_csv(comparison_csv, index=False)

    created_files: List[Path] = [runs_csv, summary_csv, comparison_csv]

    if not system_df.empty:
        system_csv = output_dir / "system_metrics.csv"
        system_df.to_csv(system_csv, index=False)
        created_files.append(system_csv)

    # 4) Matplotlib grafikleri
    created_files.extend(generate_bar_charts(comparison_df, scenarios, output_dir))

    if queue_ts_xml:
        q_chart = generate_queue_timeseries_chart(
            queue_ts_xml,
            scenarios,
            seeds,
            output_dir,
            value_col="queue_length_m",
            ylabel="Toplam Kuyruk Uzunlugu (m)",
            filename="queue_timeseries.png",
        )
        if q_chart:
            created_files.append(q_chart)
    elif ch_queue_ts:
        q_chart = generate_queue_timeseries_chart(
            ch_queue_ts,
            scenarios,
            seeds,
            output_dir,
            value_col="queue_avg",
            ylabel="Ort. Kuyruk (arac, ClickHouse)",
            filename="queue_timeseries.png",
        )
        if q_chart:
            created_files.append(q_chart)

    lat_chart = generate_system_latency_chart(system_df, output_dir)
    if lat_chart:
        created_files.append(lat_chart)

    # 5) Konsol ozeti
    print("\n=== Sabit vs Adaptif Karsilastirma Ozeti ===")
    if not comparison_df.empty:
        display_cols = ["scenario_label", "metric_label", "fixed_mean_std", "adaptive_mean_std", "improvement_pct"]
        print(comparison_df[display_cols].to_string(index=False))

    print(f"\nToplam {len(runs_df)} kosu islendi. Uretilen dosyalar ({len(created_files)}):")
    for p in created_files:
        print(f"  - {p}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
