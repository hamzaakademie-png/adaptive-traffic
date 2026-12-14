#!/usr/bin/env python3
"""
İzmit (Gazi Mustafa Kemal Bulvarı koridoru) SUMO ağı, sinyal programları,
senaryo rota/sumocfg dosyaları ve config.yaml üreticisi.

Kullanım:
    python scripts/build_izmit.py
"""
from __future__ import annotations

import math
import os
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

NET_DIR = Path(__file__).resolve().parent.parent
MAP_OSM = NET_DIR / "map.osm"
RAW_NET = NET_DIR / "net_raw.net.xml"
OUT_NET = NET_DIR / "net.net.xml"
TLS_ADD = NET_DIR / "tls_programs.add.xml"
CONFIG_YAML = NET_DIR / "config.yaml"
SCENARIOS_DIR = NET_DIR / "scenarios"

# İzmit - Gazi Mustafa Kemal Bulvarı (Yenişehir - Yahya Kaptan aksı)
# Batıdan doğuya ardışık 3 sinyalize kavşak (WGS84 lat, lon)
TARGET_JUNCTIONS = [
    {
        "id": "J1",
        "name": "Gazi Mustafa Kemal Blv. x Kavaklar Cd.",
        "lat": 40.76718,
        "lon": 29.95563,
    },
    {
        "id": "J2",
        "name": "Gazi Mustafa Kemal Blv. x Adnan Menderes Blv.",
        "lat": 40.76726,
        "lon": 29.95800,
    },
    {
        "id": "J3",
        "name": "Gazi Mustafa Kemal Blv. x Şehit Selçuk Gökdağ Sk.",
        "lat": 40.76781,
        "lon": 29.96307,
    },
]

# Sinyal program süreleri (saniye) - normal(30/30), ns_prio(40/20), ew_prio(20/40)
PROGRAMS = {
    "normal": {"ns": 30, "ew": 30},
    "ns_prio": {"ns": 40, "ew": 20},
    "ew_prio": {"ns": 20, "ew": 40},
}


def find_binary(name: str) -> str | None:
    """netconvert veya sumo ikili dosyasını sistemde veya eclipse-sumo paketinde bulur."""
    found = shutil.which(name)
    if found:
        return found
    candidates = [
        Path(r"C:\Program Files (x86)\Eclipse\Sumo\bin") / f"{name}.exe",
        Path(r"C:\Program Files\Eclipse\Sumo\bin") / f"{name}.exe",
    ]
    sumo_home = os.environ.get("SUMO_HOME")
    if sumo_home:
        candidates.insert(0, Path(sumo_home) / "bin" / f"{name}.exe")
        candidates.insert(1, Path(sumo_home) / "bin" / name)
    try:
        import sumo  # type: ignore

        pkg_bin = Path(sumo.SUMO_HOME) / "bin"
        candidates.insert(0, pkg_bin / f"{name}.exe")
        candidates.insert(1, pkg_bin / name)
    except Exception:
        pass
    for c in candidates:
        if c.exists():
            return str(c)
    return None


def run_netconvert(netconvert_bin: str) -> None:
    cmd = [
        netconvert_bin,
        "--osm-files",
        str(MAP_OSM),
        "-o",
        str(RAW_NET),
        "--tls.guess-signals",
        "true",
        "--tls.join",
        "true",
        "--tls.join-dist",
        "35",
        "--junctions.join",
        "true",
        "--junctions.join-dist",
        "25",
        "--geometry.remove",
        "true",
        "--remove-edges.isolated",
        "true",
        "--keep-edges.by-vclass",
        "passenger",
        "--output.street-names",
        "true",
        "--no-turnarounds.tls",
        "true",
        "--ramps.guess",
        "true",
    ]
    print("Running:", " ".join(cmd))
    subprocess.run(cmd, check=True)


def parse_shape(shape_str: str) -> list[tuple[float, float]]:
    pts = []
    for part in shape_str.strip().split():
        x, y = part.split(",")[:2]
        pts.append((float(x), float(y)))
    return pts


def approach_from_edge_shape(shape: list[tuple[float, float]]) -> str:
    """
    Şeridin kavşağa giriş yönüne göre yaklaşım (N/S/E/W) döndürür.
    Örn. kuzeyden güneye doğru kavşağa giren araç 'N' yaklaşımındadır.
    """
    if len(shape) < 2:
        return "E"
    # Kavşağa yaklaşan son segmentin yön vektörü
    x1, y1 = shape[-2]
    x2, y2 = shape[-1]
    dx, dy = x2 - x1, y2 - y1
    if abs(dx) < 1e-6 and abs(dy) < 1e-6 and len(shape) >= 3:
        x1, y1 = shape[0]
        dx, dy = x2 - x1, y2 - y1
    if abs(dy) >= abs(dx):
        return "N" if dy < 0 else "S"
    return "E" if dx < 0 else "W"


def map_and_rename_tls() -> tuple[dict[str, str], dict[str, dict]]:
    """
    RAW_NET içindeki trafik ışıklarından hedef 3 İzmit kavşağına en yakın olanları
    bulur, ID'lerini J1/J2/J3 olarak yeniden adlandırır ve OUT_NET'e yazar.
    """
    import sumolib  # type: ignore

    snet = sumolib.net.readNet(str(RAW_NET))
    tls_coords: dict[str, tuple[float, float]] = {}
    for tls in snet.getTrafficLights():
        tid = tls.getID()
        # TLS'in kontrol ettiği bağlantılardaki kavşak düğümlerinin ortalama koordinatı
        xs, ys = [], []
        for conn in tls.getConnections():
            in_lane = conn[0]
            node = in_lane.getEdge().getToNode()
            x, y = node.getCoord()
            xs.append(x)
            ys.append(y)
        if xs:
            mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
            lon, lat = snet.convertXY2LonLat(mx, my)
            tls_coords[tid] = (lat, lon)

    print(f"Found {len(tls_coords)} traffic lights in raw net:")
    for tid, (lat, lon) in sorted(tls_coords.items(), key=lambda kv: kv[1][1]):
        print(f"  {tid}: ({lat:.5f}, {lon:.5f})")

    mapping: dict[str, str] = {}  # old_id -> J1/J2/J3
    used_old: set[str] = set()
    meta: dict[str, dict] = {}
    for tgt in TARGET_JUNCTIONS:
        best_id = None
        best_dist = 1e9
        for tid, (lat, lon) in tls_coords.items():
            if tid in used_old:
                continue
            d = math.hypot(
                (lat - tgt["lat"]) * 111320,
                (lon - tgt["lon"]) * 111320 * math.cos(math.radians(tgt["lat"])),
            )
            if d < best_dist:
                best_dist = d
                best_id = tid
        if best_id is None or best_dist > 150:
            raise RuntimeError(
                f"Target {tgt['id']} ({tgt['name']}) için 150m içinde TLS bulunamadı "
                f"(en yakın: {best_id}, {best_dist:.1f}m)."
            )
        mapping[best_id] = tgt["id"]
        used_old.add(best_id)
        lat, lon = tls_coords[best_id]
        meta[tgt["id"]] = {
            "name": tgt["name"],
            "original_tls_id": best_id,
            "lat": round(lat, 6),
            "lon": round(lon, 6),
            "match_distance_m": round(best_dist, 1),
        }
        print(f"Mapped {best_id} -> {tgt['id']} ({tgt['name']}) [dist={best_dist:.1f}m]")

    # XML üzerinde tlLogic/@id ve connection/@tl özniteliklerini güncelle
    tree = ET.parse(RAW_NET)
    root = tree.getroot()
    for tl in root.findall("tlLogic"):
        oid = tl.attrib.get("id")
        if oid in mapping:
            tl.attrib["id"] = mapping[oid]
    for conn in root.findall("connection"):
        oid = conn.attrib.get("tl")
        if oid in mapping:
            conn.attrib["tl"] = mapping[oid]

    tree.write(OUT_NET, encoding="utf-8", xml_declaration=True)
    print(f"Wrote renamed network to {OUT_NET}")
    return mapping, meta


def generate_tls_programs_and_config(meta: dict[str, dict]) -> None:
    """
    OUT_NET'i okuyarak:
      1) tls_programs.add.xml (normal, ns_prio, ew_prio; sarı fazlar korunur)
      2) config.yaml (kavşak listesi, şerit->yaklaşım eşlemesi, eşikler)
    dosyalarını üretir.
    """
    tree = ET.parse(OUT_NET)
    root = tree.getroot()

    # Edge -> lane shape haritası
    edge_shapes: dict[str, list[tuple[float, float]]] = {}
    edge_lanes: dict[str, list[str]] = {}
    for edge in root.findall("edge"):
        eid = edge.attrib["id"]
        if eid.startswith(":"):
            continue
        lanes = edge.findall("lane")
        edge_lanes[eid] = [l.attrib["id"] for l in lanes]
        if lanes and "shape" in lanes[0].attrib:
            edge_shapes[eid] = parse_shape(lanes[0].attrib["shape"])

    # TLS bazında linkIndex -> approach ve lane -> approach
    tls_link_approach: dict[str, dict[int, str]] = {}
    tls_lane_approach: dict[str, dict[str, str]] = {}
    for conn in root.findall("connection"):
        tid = conn.attrib.get("tl")
        if tid not in meta:
            continue
        from_edge = conn.attrib["from"]
        from_lane_idx = conn.attrib["fromLane"]
        link_idx = int(conn.attrib["linkIndex"])
        lane_id = f"{from_edge}_{from_lane_idx}"
        app = approach_from_edge_shape(edge_shapes.get(from_edge, []))
        tls_link_approach.setdefault(tid, {})[link_idx] = app
        tls_lane_approach.setdefault(tid, {})[lane_id] = app

    # tls_programs.add.xml oluştur
    add_root = ET.Element("additional")
    add_root.text = "\n"

    for tl in root.findall("tlLogic"):
        tid = tl.attrib.get("id")
        if tid not in meta:
            continue
        tl_type = tl.attrib.get("type", "static")
        offset = tl.attrib.get("offset", "0")
        phases = list(tl.findall("phase"))
        link_apps = tls_link_approach.get(tid, {})

        # Her fazı sınıflandır: yellow / allred / ns_green / ew_green
        phase_classes: list[str] = []
        # Tüm fazlarda yeşil kalan bağlantılar (serbest sağa dönüş vb.) sınıflamayı
        # bozmasın diye yok sayılır; içinde sarı olan her faz bir geçiş (sarı) fazıdır.
        n_links = len(phases[0].attrib["state"]) if phases else 0
        always_green = {
            i for i in range(n_links)
            if all(p.attrib["state"][i] in ("G", "g") for p in phases)
        }
        for p in phases:
            st = p.attrib["state"]
            has_g = any(ch in ("G", "g") for i, ch in enumerate(st) if i not in always_green)
            has_y = ("y" in st) or ("Y" in st)
            if has_y or not has_g:
                phase_classes.append("yellow" if has_y else "allred")
                continue
            ns_cnt = 0
            ew_cnt = 0
            for idx, ch in enumerate(st):
                if idx in always_green:
                    continue
                if ch in ("G", "g"):
                    app = link_apps.get(idx, "E")
                    if app in ("N", "S"):
                        ns_cnt += 1
                    else:
                        ew_cnt += 1
            phase_classes.append("ns_green" if ns_cnt > ew_cnt else "ew_green")

        # Eğer tüm yeşil fazlar aynı gruba düşmüşse, en az birini diğer gruba ayırma kontrolü
        ns_indices = [i for i, c in enumerate(phase_classes) if c == "ns_green"]
        ew_indices = [i for i, c in enumerate(phase_classes) if c == "ew_green"]
        print(
            f"TLS {tid}: {len(phases)} phases -> classes={phase_classes} "
            f"(ns={len(ns_indices)}, ew={len(ew_indices)})"
        )

        for prog_id, durs in PROGRAMS.items():
            tl_el = ET.SubElement(
                add_root,
                "tlLogic",
                {"id": tid, "type": tl_type, "programID": prog_id, "offset": offset},
            )
            tl_el.text = "\n        "
            tl_el.tail = "\n"
            for i, p in enumerate(phases):
                cls = phase_classes[i]
                orig_dur = float(p.attrib["duration"])
                if cls == "yellow":
                    # Sarı fazları (3-4 sn) koru
                    new_dur = max(3, min(4, int(round(orig_dur))))
                elif cls == "allred":
                    new_dur = max(1, int(round(orig_dur)))
                elif cls == "ns_green":
                    new_dur = max(5, int(round(durs["ns"] / max(1, len(ns_indices)))))
                else:  # ew_green
                    new_dur = max(5, int(round(durs["ew"] / max(1, len(ew_indices)))))
                p_el = ET.SubElement(
                    tl_el, "phase", {"duration": str(new_dur), "state": p.attrib["state"]}
                )
                p_el.tail = "\n        " if i < len(phases) - 1 else "\n    "

    ET.indent(add_root, space="    ")
    ET.ElementTree(add_root).write(TLS_ADD, encoding="utf-8", xml_declaration=True)
    print(f"Wrote {TLS_ADD}")

    # config.yaml oluştur (SOZLESME.md ile uyumlu)
    junctions_cfg = {}
    for tgt in TARGET_JUNCTIONS:
        jid = tgt["id"]
        lane_map = dict(sorted(tls_lane_approach.get(jid, {}).items()))
        approaches_summary: dict[str, list[str]] = {"N": [], "S": [], "E": [], "W": []}
        for lid, app in lane_map.items():
            approaches_summary[app].append(lid)
        junctions_cfg[jid] = {
            "name": meta[jid]["name"],
            "original_tls_id": meta[jid]["original_tls_id"],
            "coordinates": {"lat": meta[jid]["lat"], "lon": meta[jid]["lon"]},
            "programs": ["normal", "ns_prio", "ew_prio"],
            "default_program": "normal",
            "lane_approaches": lane_map,
            "approaches": approaches_summary,
        }

    cfg = {
        "network": {
            "name": "izmit",
            "description": "İzmit merkez Gazi Mustafa Kemal Bulvarı koridoru (3 ardışık sinyalize kavşak)",
            "bbox": {"south": 40.7640, "west": 29.9525, "north": 40.7705, "east": 29.9705},
            "net_file": "net.net.xml",
            "tls_programs_file": "tls_programs.add.xml",
        },
        "tls_ids": [t["id"] for t in TARGET_JUNCTIONS],
        "approach_groups": {
            "ns": ["N", "S"],
            "ew": ["E", "W"],
        },
        "programs": {
            "normal": {"ns_green_sec": 30, "ew_green_sec": 30, "yellow_sec": 3},
            "ns_prio": {"ns_green_sec": 40, "ew_green_sec": 20, "yellow_sec": 3},
            "ew_prio": {"ns_green_sec": 20, "ew_green_sec": 40, "yellow_sec": 3},
        },
        "thresholds": {
            "low_queue_max": 2.5,
            "low_wait_max": 40.0,
            "q_high": 7.0,
            "q_high_exit": 4.0,
            "wait_high": 150.0,
            "wait_high_exit": 90.0,
            "n_consec": 2,
            "min_hold_sec": 120,
            "smoothing_windows": 6,
            "direction_ratio": 1.3,
            "flip_q_high": 12.0,
            "flip_ratio": 1.8,
        },
        "scenarios": {
            "s0_normal": {
                "sumocfg": "s0_normal.sumocfg",
                "route_file": "scenarios/s0_normal.rou.xml",
                "description": "Tüm yönlerde dengeli 1 saatlik normal trafik akışı",
            },
            "s1_surge": {
                "sumocfg": "s1_surge.sumocfg",
                "route_file": "scenarios/s1_surge.rou.xml",
                "description": "900-1800 sn arası ana koridorda (D-B) 2.5-3x ani talep artışı",
            },
            "s2_closure": {
                "sumocfg": "s2_closure.sumocfg",
                "route_file": "scenarios/s2_closure.rou.xml",
                "description": "900-2400 sn arası J2 kavşağında yan yoldan (K-G Adnan Menderes Blv.) yoğun katılım ve şerit daralması",
            },
        },
        "junctions": junctions_cfg,
    }

    with open(CONFIG_YAML, "w", encoding="utf-8") as f:
        yaml.safe_dump(cfg, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
    print(f"Wrote {CONFIG_YAML}")


def main() -> int:
    netconvert_bin = find_binary("netconvert")
    if not netconvert_bin:
        print("ERROR: netconvert bulunamadı. SUMO kurulu değil veya PATH/eclipse-sumo yok.")
        return 1
    if not MAP_OSM.exists():
        print(f"ERROR: {MAP_OSM} bulunamadı.")
        return 1
    run_netconvert(netconvert_bin)
    _, meta = map_and_rename_tls()
    generate_tls_programs_and_config(meta)
    return 0


if __name__ == "__main__":
    sys.exit(main())
