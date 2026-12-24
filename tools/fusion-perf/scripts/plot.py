#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Modified by Datazip Inc. in 2026

"""Graph of one benchmark run (benchmark.sh run): TPC-H Q1 latency over time for both arms, with
every commit marked.

  plot.py <run-dir>      writes <run-dir>/report.html

The page has the two arms in one chart, then each arm in its own chart. A latency line joins the
arm's queries (query-<ARM>.csv: start time, runtime). Each commit of commits-<ARM>.csv is a cross
in a strip under the line, one colour per type (ingestion, lite, medium, full,
rewrite_data_files), with a dotted line up to the latency line at the commit's time, interpolated
between the queries around it. A last chart has one point per compaction run at its commit time:
its requested vcore-seconds divided by its runtime, the vcores it held on average. Runs written
before core_seconds existed use cores instead.

Zoom by dragging, double-click to reset, hover for details, click a legend entry to hide it.
Needs Python 3 only; the page loads plotly.js from its CDN.
"""

import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ARMS = ("FUSION", "SPARK")
LINE_COLOURS = {"FUSION": "#1f77b4", "SPARK": "#ff7f0e"}
# per arm, so the arms' crosses differ in the combined chart
TYPE_COLOURS = {
    "FUSION": {"ingestion": "#2ca02c", "lite": "#d62728", "medium": "#8c564b", "full": "#e377c2"},
    "SPARK": {"ingestion": "#17becf", "rewrite_data_files": "#9467bd"},
}
OTHER_COLOUR = "#7f7f7f"


def parse_time(text):
    """An ISO-8601 UTC time of the CSVs (Z, any fraction): epoch ms."""
    text = text.strip()
    if text.endswith("Z"):
        text = text[:-1]
    date, _, clock = text.partition("T")
    whole, _, fraction = clock.partition(".")
    moment = datetime.fromisoformat(date + "T" + whole).replace(tzinfo=timezone.utc)
    return moment.timestamp() * 1000 + (float("0." + fraction) * 1000 if fraction else 0)


def rows(path):
    if not path.exists():
        return []
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def queries(run, arm):
    """(time ms, latency s, compaction time so far s), oldest first."""
    out = []
    for r in rows(run / f"query-{arm}.csv"):
        out.append((parse_time(r["time"]), int(r["runtime"]) / 1000, int(r["compaction_time"]) / 1000))
    return sorted(out)


def commits(run, arm):
    """Per type: (commit time ms, hover text), in file order."""
    out = {}
    for r in rows(run / f"commits-{arm}.csv"):
        t = parse_time(r["time"])
        text = f"{r['type']}: {r['detail']}"
        if r["start"]:
            text += (f"<br>{(t - parse_time(r['start'])) / 1000:.1f} s, executors {r['executors']},"
                     f" cores {r['cores']}, peak memory {mib(r['memory_bytes'])}")
        out.setdefault(r["type"], []).append((t, text))
    return out


def vcores(run, arm):
    """Per compaction type: (commit time ms, vcore-seconds / runtime, hover text), in file order."""
    out = {}
    for r in rows(run / f"commits-{arm}.csv"):
        if not r["start"]:
            continue
        t = parse_time(r["time"])
        seconds = (t - parse_time(r["start"])) / 1000
        if r.get("core_seconds") and seconds > 0:
            y = float(r["core_seconds"]) / seconds
            text = f"{r['core_seconds']} vcore-s in {seconds:.1f} s"
        elif r["cores"]:
            y = float(r["cores"])
            text = f"cores {r['cores']} (no core_seconds), {seconds:.1f} s"
        else:
            continue
        out.setdefault(r["type"], []).append((t, y, f"{r['type']} {r['detail']}: {text}"))
    return out


def vcore_traces(arm, by_type):
    return [{
        "type": "scatter", "mode": "markers", "name": f"{arm} {kind}",
        "x": [iso(t) for t, _, _ in marks], "y": [y for _, y, _ in marks],
        "text": [text for _, _, text in marks],
        "marker": {"symbol": "circle" if arm == "FUSION" else "diamond", "size": 9,
                   "color": TYPE_COLOURS[arm].get(kind, OTHER_COLOUR)},
        "hovertemplate": "%{x}<br>%{y:.2f} vcores<br>%{text}<extra>" + arm + "</extra>",
    } for kind, marks in by_type.items()]


def mib(value):
    return f"{int(value) / 2**20:.0f} MiB" if value else "-"


def latency_at(points, t):
    """The arm's latency at t: interpolated between the queries around it, the nearest outside."""
    if not points:
        return 0
    if t <= points[0][0]:
        return points[0][1]
    for (t0, y0, _), (t1, y1, _) in zip(points, points[1:]):
        if t <= t1:
            return y0 + (y1 - y0) * (t - t0) / (t1 - t0) if t1 > t0 else y1
    return points[-1][1]


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec="seconds")


def traces(arm, points, by_type, strip_y, axis):
    """The arm's latency line, and per commit type a cross on the strip with dotted lines up."""
    line = LINE_COLOURS[arm]
    out = [{
        "type": "scatter", "mode": "lines+markers", "name": f"{arm} Q1 latency",
        "legendgroup": arm, "x": [iso(t) for t, _, _ in points], "y": [y for _, y, _ in points],
        "line": {"color": line}, "xaxis": axis[0], "yaxis": axis[1],
        "text": [f"compaction so far {c:.1f} s" for _, _, c in points],
        "hovertemplate": "%{x}<br>Q1 %{y:.2f} s<br>%{text}<extra>" + arm + "</extra>",
    }]
    for kind, marks in by_type.items():
        colour = TYPE_COLOURS[arm].get(kind, OTHER_COLOUR)
        # dotted connectors: one trace, segments split by None
        xs, ys = [], []
        for t, _ in marks:
            xs += [iso(t), iso(t), None]
            ys += [strip_y, latency_at(points, t), None]
        group = f"{arm}-{kind}"
        out.append({
            "type": "scatter", "mode": "lines", "x": xs, "y": ys, "legendgroup": group,
            "showlegend": False, "hoverinfo": "skip", "xaxis": axis[0], "yaxis": axis[1],
            "line": {"color": colour, "dash": "dot", "width": 1},
        })
        out.append({
            "type": "scatter", "mode": "markers", "name": f"{arm} {kind} commit",
            "legendgroup": group, "x": [iso(t) for t, _ in marks], "y": [strip_y] * len(marks),
            "text": [text for _, text in marks], "xaxis": axis[0], "yaxis": axis[1],
            "marker": {"symbol": "x", "size": 9, "color": colour},
            "hovertemplate": "%{x}<br>%{text}<extra>" + arm + "</extra>",
        })
    return out


def main():
    if len(sys.argv) != 2:
        sys.exit("usage: plot.py <run-dir>")
    run = Path(sys.argv[1])
    if not run.is_dir():
        sys.exit(f"no run directory {run}")
    data = {arm: (queries(run, arm), commits(run, arm)) for arm in ARMS}
    top = max([y for points, _ in data.values() for _, y, _ in points] or [1])
    # strips under zero: one row per arm in the combined chart
    combined, stacked = [], []
    for i, arm in enumerate(ARMS):
        points, by_type = data[arm]
        combined += traces(arm, points, by_type, -top * 0.06 * (i + 1), ("x", "y"))
        stacked += traces(arm, points, by_type, -top * 0.06, ("x2", "y2") if i else ("x", "y"))
    for trace in stacked:
        # the combined chart's legend names every series
        trace["showlegend"] = False
    axis = {"title": "query latency (s)", "range": [-top * 0.15, top * 1.1], "zeroline": True}
    combined_layout = {
        "title": "Q1 latency, both arms", "xaxis": {"title": "time (UTC)", "rangeslider": {}},
        "yaxis": axis, "hovermode": "closest", "height": 600,
    }
    stacked_layout = {
        "title": "Q1 latency per arm (top FUSION, bottom SPARK)", "height": 800,
        "grid": {"rows": 2, "columns": 1, "pattern": "independent"}, "hovermode": "closest",
        "xaxis": {"title": "time (UTC)"}, "yaxis": dict(axis, domain=[0.55, 1]),
        "yaxis2": dict(axis, domain=[0, 0.45]), "xaxis2": {"matches": "x"},
    }
    vcore = [trace for arm in ARMS for trace in vcore_traces(arm, vcores(run, arm))]
    vcore_layout = {
        "title": "Compaction vcore-seconds / runtime (FUSION circles, SPARK diamonds)",
        "xaxis": {"title": "time (UTC)"}, "yaxis": {"title": "vcores", "rangemode": "tozero"},
        "hovermode": "closest", "height": 500,
    }
    page = f"""<!doctype html>
<html><head><meta charset="utf-8"><title>pf-bm {run.name}</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script></head>
<body style="font-family: sans-serif">
<h2>pf-bm run {run.name}</h2>
<p>Drag to zoom, double-click to reset, click a legend entry to hide it. Crosses are commits;
the dotted line joins each to the latency line at its time.</p>
<div id="combined"></div><div id="stacked"></div><div id="vcores"></div>
<script>
Plotly.newPlot("combined", {json.dumps(combined)}, {json.dumps(combined_layout)});
Plotly.newPlot("stacked", {json.dumps(stacked)}, {json.dumps(stacked_layout)});
Plotly.newPlot("vcores", {json.dumps(vcore)}, {json.dumps(vcore_layout)});
</script></body></html>
"""
    out = run / "report.html"
    out.write_text(page)
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
