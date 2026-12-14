#!/usr/bin/env python3
"""
net.net.xml ve config.yaml'dan S0 (Normal), S1 (Ani Talep / Surge) ve
S2 (Bozulma / J2 Şerit Kapanması + Yan Yol Katılımı) senaryo rota dosyalarını,
ek dosya (rerouter) ve .sumocfg dosyalarını üretir.

Tüm <flow> tanımları `probability` özniteliğiyle 3600 sn boyunca çalışır;
böylece aynı rota dosyası farklı `--seed` değerleriyle tekrarlanabilir
ve adil (fixed vs adaptive) karşılaştırma sağlar.
"""
from __future__ import annotations

import collections
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

NET_DIR = Path(__file__).resolve().parent.parent
NET_FILE = NET_DIR / "net.net.xml"
CONFIG_YAML = NET_DIR / "config.yaml"
SCENARIOS_DIR = NET_DIR / "scenarios"
# Tüm akış olasılıklarına uygulanan talep çarpanı (pilot kalibrasyonu ile seçildi).
# Ortam değişkeni DEMAND_SCALE ile değiştirilebilir.
import os  # noqa: E402
DEMAND_SCALE = float(os.environ.get("DEMAND_SCALE", "1.5"))


def build_edge_graph(root: ET.Element) -> tuple[dict[str, set[str]], dict[str, set[str]], dict[str, dict]]:
    """Normal (dahili olmayan) kenarlar arası yönlü bağlantı grafını ve kenar özelliklerini çıkarır."""
    edges_info: dict[str, dict] = {}
    for edge in root.findall("edge"):
        eid = edge.attrib["id"]
        if eid.startswith(":"):
            continue
        lanes = edge.findall("lane")
        if not lanes:
            continue
        edges_info[eid] = {
            "from_node": edge.attrib.get("from", ""),
            "to_node": edge.attrib.get("to", ""),
            "name": edge.attrib.get("name", ""),
            "num_lanes": len(lanes),
            "length": float(lanes[0].attrib.get("length", "0")),
            "lanes": [l.attrib["id"] for l in lanes],
        }

    fwd: dict[str, set[str]] = collections.defaultdict(set)
    rev: dict[str, set[str]] = collections.defaultdict(set)
    for conn in root.findall("connection"):
        fe = conn.attrib.get("from", "")
        te = conn.attrib.get("to", "")
        if fe in edges_info and te in edges_info and fe != te:
            fwd[fe].add(te)
            rev[te].add(fe)
    return fwd, rev, edges_info


def bfs_path(graph: dict[str, set[str]], start: str, goal: str, max_depth: int = 25) -> list[str] | None:
    if start == goal:
        return [start]
    q = collections.deque([(start, [start])])
    visited = {start}
    while q:
        cur, path = q.popleft()
        if len(path) > max_depth:
            continue
        for nxt in graph.get(cur, ()):
            if nxt == goal:
                return path + [nxt]
            if nxt not in visited:
                visited.add(nxt)
                q.append((nxt, path + [nxt]))
    return None


def find_best_corridor_pair(
    fwd: dict[str, set[str]],
    rev: dict[str, set[str]],
    edges_info: dict[str, dict],
    must_pass_edges: list[str],
) -> tuple[str, str] | None:
    """
    Verilen kavşak giriş kenarlarından sırayla geçebilen (entry_edge -> exit_edge)
    çiftini bulur. Giriş kenarını 2-4 adım geriye, çıkış kenarını 2-4 adım ileriye uzatır.
    """
    # Önce ara kenarlar arasında geçerli yol var mı bak
    valid_seq: list[str] = []
    for e in must_pass_edges:
        if e in edges_info:
            valid_seq.append(e)
    if not valid_seq:
        return None

    # İlk kenardan geriye doğru 3 adıma kadar en uzun/uygun başlangıç kenarını bul
    start = valid_seq[0]
    cur = start
    for _ in range(3):
        preds = [p for p in rev.get(cur, ()) if p != cur and edges_info[p]["length"] >= 20]
        if not preds:
            break
        # Aynı cadde adına sahip olanı tercih et
        same_name = [p for p in preds if edges_info[p]["name"] and edges_info[p]["name"] == edges_info[cur]["name"]]
        cur = (same_name or preds)[0]
    origin = cur

    # Son kenardan ileriye doğru 3 adıma kadar uygun bitiş kenarını bul
    end = valid_seq[-1]
    cur = end
    for _ in range(3):
        succs = [s for s in fwd.get(cur, ()) if s != cur and edges_info[s]["length"] >= 20]
        if not succs:
            break
        same_name = [s for s in succs if edges_info[s]["name"] and edges_info[s]["name"] == edges_info[cur]["name"]]
        cur = (same_name or succs)[0]
    dest = cur

    # origin -> dest yolunu doğrula
    if bfs_path(fwd, origin, dest):
        return origin, dest
    if bfs_path(fwd, valid_seq[0], dest):
        return valid_seq[0], dest
    if bfs_path(fwd, origin, valid_seq[-1]):
        return origin, valid_seq[-1]
    if len(valid_seq) >= 2 and bfs_path(fwd, valid_seq[0], valid_seq[-1]):
        return valid_seq[0], valid_seq[-1]
    return None


def unique_edges_for_approach(junction_cfg: dict, approach: str) -> list[str]:
    lanes = junction_cfg.get("approaches", {}).get(approach, [])
    seen = []
    for lid in lanes:
        eid = lid.rsplit("_", 1)[0]
        if eid not in seen:
            seen.append(eid)
    return seen


def pick_crossing_pair(
    fwd: dict[str, set[str]],
    rev: dict[str, set[str]],
    edges_info: dict[str, dict],
    in_edges: list[str],
) -> tuple[str, str] | None:
    for ie in in_edges:
        # 1-2 adım geri, 1-2 adım ileri
        orig = ie
        for _ in range(2):
            preds = [p for p in rev.get(orig, ()) if p != orig and edges_info[p]["length"] >= 15]
            if not preds:
                break
            same = [p for p in preds if edges_info[p]["name"] and edges_info[p]["name"] == edges_info[orig]["name"]]
            orig = (same or preds)[0]
        # Çıkış kenarı bul (ie'den en az 1 adım ileride, orig'den farklı)
        q = collections.deque([(ie, 0)])
        seen = {ie}
        best_dest = None
        while q:
            cur, d = q.popleft()
            if 1 <= d <= 3 and cur != orig and edges_info[cur]["length"] >= 15:
                best_dest = cur
                if d >= 2:
                    break
            if d < 3:
                for nxt in fwd.get(cur, ()):
                    if nxt not in seen:
                        seen.add(nxt)
                        q.append((nxt, d + 1))
        if best_dest and bfs_path(fwd, orig, best_dest):
            return orig, best_dest
    return None


def write_routes_file(path: Path, flows: list[dict], header_comment: str) -> None:
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f"<!-- {header_comment} -->",
        '<routes xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
        'xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/routes_file.xsd">',
        '    <vType id="car" accel="2.6" decel="4.5" sigma="0.5" length="4.5" minGap="2.5" maxSpeed="13.89" guiShape="passenger"/>',
        "",
    ]
    for fl in flows:
        attrs = [
            f'id="{fl["id"]}"',
            'type="car"',
            f'from="{fl["from"]}"',
            f'to="{fl["to"]}"',
            f'begin="{fl["begin"]}"',
            f'end="{fl["end"]}"',
            f'probability="{min(1.0, fl["probability"] * DEMAND_SCALE):.4f}"',
            'departLane="best"',
            'departSpeed="max"',
        ]
        lines.append("    <flow " + " ".join(attrs) + "/>")
    lines.append("</routes>\n")
    path.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {path} ({len(flows)} flows)")


def write_sumocfg(path: Path, route_rel: str, extra_add: list[str] | None = None) -> None:
    add_files = ["tls_programs.add.xml"] + (extra_add or [])
    add_str = ",".join(add_files)
    content = f"""<?xml version="1.0" encoding="UTF-8"?>
<configuration xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
               xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/sumoConfiguration.xsd">
    <input>
        <net-file value="net.net.xml"/>
        <route-files value="{route_rel}"/>
        <additional-files value="{add_str}"/>
    </input>
    <time>
        <begin value="0"/>
        <end value="3600"/>
        <step-length value="1"/>
    </time>
    <processing>
        <ignore-route-errors value="true"/>
        <time-to-teleport value="300"/>
    </processing>
    <report>
        <no-step-log value="true"/>
    </report>
</configuration>
"""
    path.write_text(content, encoding="utf-8")
    print(f"Wrote {path}")


def main() -> int:
    SCENARIOS_DIR.mkdir(parents=True, exist_ok=True)
    cfg = yaml.safe_load(CONFIG_YAML.read_text(encoding="utf-8"))
    tree = ET.parse(NET_FILE)
    root = tree.getroot()
    fwd, rev, edges_info = build_edge_graph(root)

    j1 = cfg["junctions"]["J1"]
    j2 = cfg["junctions"]["J2"]
    j3 = cfg["junctions"]["J3"]

    # 1) Ana koridor (Batı -> Doğu: W yaklaşımları, Doğu -> Batı: E yaklaşımları)
    w_edges = (
        unique_edges_for_approach(j1, "W")[:1]
        + unique_edges_for_approach(j2, "W")[:1]
        + unique_edges_for_approach(j3, "W")[:1]
    )
    e_edges = (
        unique_edges_for_approach(j3, "E")[:1]
        + unique_edges_for_approach(j2, "E")[:1]
        + unique_edges_for_approach(j1, "E")[:1]
    )

    wb_to_eb = find_best_corridor_pair(fwd, rev, edges_info, w_edges)
    eb_to_wb = find_best_corridor_pair(fwd, rev, edges_info, e_edges)
    print("Main corridor W->E:", wb_to_eb)
    print("Main corridor E->W:", eb_to_wb)

    # 2) Her kavşak için yan yol (Kuzey ve Güney yaklaşımları)
    cross_pairs: dict[str, tuple[str, str]] = {}
    for jid, jcfg in [("J1", j1), ("J2", j2), ("J3", j3)]:
        for app in ("N", "S"):
            in_e = unique_edges_for_approach(jcfg, app)
            pair = pick_crossing_pair(fwd, rev, edges_info, in_e)
            if pair:
                cross_pairs[f"{jid}_{app}"] = pair
                print(f"Crossing {jid}_{app}: {pair}")

    # Baz akış listesi (S0 Normal)
    s0_flows: list[dict] = []
    if wb_to_eb:
        s0_flows.append({"id": "ew_west_to_east", "from": wb_to_eb[0], "to": wb_to_eb[1], "begin": 0, "end": 3600, "probability": 0.14})
    if eb_to_wb:
        s0_flows.append({"id": "ew_east_to_west", "from": eb_to_wb[0], "to": eb_to_wb[1], "begin": 0, "end": 3600, "probability": 0.14})

    # Kavşak bazlı yan yol dengeli akışları
    side_probs = {
        "J1_N": 0.06, "J1_S": 0.06,
        "J2_N": 0.08, "J2_S": 0.08,
        "J3_N": 0.05, "J3_S": 0.05,
    }
    for key, pair in cross_pairs.items():
        s0_flows.append({
            "id": f"ns_{key.lower()}_base",
            "from": pair[0],
            "to": pair[1],
            "begin": 0,
            "end": 3600,
            "probability": side_probs.get(key, 0.06),
        })

    # S0: Normal
    write_routes_file(
        SCENARIOS_DIR / "s0_normal.rou.xml",
        s0_flows,
        "S0 Normal: Tüm yönlerde dengeli 1 saatlik (3600 sn) trafik akışı",
    )
    write_sumocfg(NET_DIR / "s0_normal.sumocfg", "scenarios/s0_normal.rou.xml")

    # S1: Ani Talep (900-1800 sn arası ana koridorda 2.5-3 kat talep artışı)
    s1_flows = list(s0_flows)
    if wb_to_eb:
        s1_flows.append({
            "id": "ew_west_to_east_surge",
            "from": wb_to_eb[0],
            "to": wb_to_eb[1],
            "begin": 900,
            "end": 1800,
            "probability": 0.24,  # 0.14 + 0.24 = 0.38 (~2.7x)
        })
    if eb_to_wb:
        s1_flows.append({
            "id": "ew_east_to_west_surge",
            "from": eb_to_wb[0],
            "to": eb_to_wb[1],
            "begin": 900,
            "end": 1800,
            "probability": 0.20,  # 0.14 + 0.20 = 0.34 (~2.4x)
        })
    write_routes_file(
        SCENARIOS_DIR / "s1_surge.rou.xml",
        s1_flows,
        "S1 Ani Talep (Surge): 900-1800 sn arası Gazi Mustafa Kemal Blv. (D-B) akışı ~2.5x artar",
    )
    write_sumocfg(NET_DIR / "s1_surge.sumocfg", "scenarios/s1_surge.rou.xml")

    # S2: Bozulma (J2'de şerit kapanması + Adnan Menderes Blv. yan yolundan yüksek katılım)
    s2_flows = list(s0_flows)
    for key in ("J2_N", "J2_S"):
        if key in cross_pairs:
            s2_flows.append({
                "id": f"ns_{key.lower()}_surge",
                "from": cross_pairs[key][0],
                "to": cross_pairs[key][1],
                "begin": 900,
                "end": 2400,
                "probability": 0.22,  # 0.08 + 0.22 = 0.30 (~3.75x)
            })
    write_routes_file(
        SCENARIOS_DIR / "s2_closure.rou.xml",
        s2_flows,
        "S2 Bozulma (Closure/Disruption): 900-2400 sn arası J2'de şerit kapanması ve yan yoldan (K-G) yoğun katılım",
    )

    # J2'de çok şeritli bir giriş kenarı varsa 0. şeridi 900-2400 sn arası kapat
    closure_extra: list[str] = []
    j2_w_edges = unique_edges_for_approach(j2, "W") + unique_edges_for_approach(j2, "E")
    multi_lane_edge = None
    for eid in j2_w_edges:
        if eid in edges_info and edges_info[eid]["num_lanes"] >= 2:
            multi_lane_edge = eid
            break

    if multi_lane_edge:
        closed_lane = f"{multi_lane_edge}_0"
        rerouter_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<!-- S2 Bozulma: J2 girişinde 900-2400 sn arası sağ şerit ({closed_lane}) kapanması -->
<additional xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
            xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/additional_file.xsd">
    <rerouter id="j2_lane_closure" edges="{multi_lane_edge}">
        <interval begin="900" end="2400">
            <closingLaneReroute id="{closed_lane}" disallow="passenger"/>
        </interval>
    </rerouter>
</additional>
"""
        (SCENARIOS_DIR / "s2_closure.add.xml").write_text(rerouter_xml, encoding="utf-8")
        closure_extra.append("scenarios/s2_closure.add.xml")
        print(f"Wrote scenarios/s2_closure.add.xml (closing lane {closed_lane})")
    else:
        print("Note: J2 D-B girişinde >=2 şeritli kenar yok; S2 yalnızca yan yol yüksek katılımı ile kuruldu.")

    write_sumocfg(NET_DIR / "s2_closure.sumocfg", "scenarios/s2_closure.rou.xml", closure_extra)
    return 0


if __name__ == "__main__":
    sys.exit(main())
