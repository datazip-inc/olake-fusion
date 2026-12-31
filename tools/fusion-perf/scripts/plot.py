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

  plot.py <run-dir> [--sf N]      writes <run-dir>/report.html; benchmark.sh run calls it

The page opens with a summary: the scale factor (--sf, else sf of prepared.properties, which
benchmark.sh copies from the last prepare into the run directory), the compaction crons from
result.json, and Fusion against Spark for the mean compaction duration, the total compaction
duration and vcore-seconds, and the mean Q1 latency, each change as (Fusion - Spark) / Spark.
Then the two arms in one chart, then each arm in its own chart. A latency line joins the arm's
queries (query-<ARM>.csv: start time, runtime). Each commit of commits-<ARM>.csv is a cross
in a strip under the line, one colour per type (ingestion, lite, medium, full,
rewrite_data_files), with a dotted line up to the latency line at the commit's time, interpolated
between the queries around it. A last chart has one point per compaction run at its commit time:
its requested vcore-seconds. Runs written before core_seconds existed are left out of it. Failed
queries (status FAILED) are left out of the latencies and the mean, and counted per arm. Then each
arm's health score at every snapshot Fusion checked during the run (health-<ARM>.json), with
Fusion's Warning and Critical limits. A table
of what each compaction did closes the page, from snapshots-<ARM>.json and processes-FUSION.json
(written at the end of a run). Times are shown in IST (UTC + 5:30).

Zoom by dragging, double-click to reset, hover for details, click a legend entry to hide it.
Needs Python 3 only; the page loads plotly.js from its CDN.
"""

import csv
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ARMS = ("FUSION", "SPARK")
LINE_COLOURS = {"FUSION": "#1f77b4", "SPARK": "#ff7f0e"}
# per arm, so the arms' crosses differ in the combined chart
TYPE_COLOURS = {
    "FUSION": {"ingestion": "#2ca02c", "lite": "#d62728", "medium": "#8c564b", "full": "#e377c2"},
    "SPARK": {"ingestion": "#17becf", "rewrite_data_files": "#9467bd"},
}
OTHER_COLOUR = "#7f7f7f"
IST = timezone(timedelta(hours=5, minutes=30))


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
    """(time ms, latency s, compaction time so far s) of the queries that ran, oldest first."""
    out = []
    for r in rows(run / f"query-{arm}.csv"):
        if r.get("status") == "FAILED" or not r["runtime"]:
            continue
        out.append((parse_time(r["time"]), int(r["runtime"]) / 1000, int(r["compaction_time"]) / 1000))
    return sorted(out)


def failed_queries(run, arm):
    return sum(1 for r in rows(run / f"query-{arm}.csv") if r.get("status") == "FAILED")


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
    """Per compaction type: (commit time ms, vcore-seconds, hover text), in file order."""
    out = {}
    for r in rows(run / f"commits-{arm}.csv"):
        if not r["start"] or not r.get("core_seconds"):
            continue
        t = parse_time(r["time"])
        seconds = (t - parse_time(r["start"])) / 1000
        y = float(r["core_seconds"])
        text = f"{y:.1f} vcore-s in {seconds:.1f} s"
        out.setdefault(r["type"], []).append((t, y, f"{r['type']} {r['detail']}: {text}"))
    return out


def compactions(run, arm):
    """(duration s, vcore-seconds or None) of every compaction run, in file order."""
    out = []
    for r in rows(run / f"commits-{arm}.csv"):
        if r["start"]:
            seconds = (parse_time(r["time"]) - parse_time(r["start"])) / 1000
            out.append((seconds, float(r["core_seconds"]) if r.get("core_seconds") else None))
    return out


def change(fusion, spark):
    """A summary cell: the formula and the change of Fusion against Spark, in percent."""
    if fusion is None or spark is None or spark == 0:
        return "not available"
    pct = (fusion - spark) / spark * 100
    return f"({fusion:.2f} &minus; {spark:.2f}) / {spark:.2f} = {'+' if pct >= 0 else '&minus;'}{abs(pct):.1f} %"


def summary(run, sf):
    """HTML tables of the scale factor, the crons and Fusion against Spark."""
    result = json.loads((run / "result.json").read_text()) if (run / "result.json").exists() else {}
    settings = result.get("settings", {})
    if not sf and (run / "prepared.properties").exists():
        for line in (run / "prepared.properties").read_text().splitlines():
            if line.startswith("sf="):
                sf = line[3:].strip()

    def setting(key):
        return f"<code>{settings[key]}</code>" if settings.get(key) else "not set"

    stats = {}
    for arm in ARMS:
        runs = compactions(run, arm)
        durations = [d for d, _ in runs]
        cores = [c for _, c in runs]
        latencies = [y for _, y, _ in queries(run, arm)]
        stats[arm] = {
            "n": len(runs),
            "mean": sum(durations) / len(durations) if durations else None,
            "total": sum(durations) if durations else None,
            "cores": sum(cores) if cores and None not in cores else None,
            "q": len(latencies),
            "q1": sum(latencies) / len(latencies) if latencies else None,
        }

    def row(name, key, digits, count=None):
        cells = []
        for arm in ARMS:
            value = stats[arm][key]
            cell = "not available" if value is None else f"{value:,.{digits}f}"
            if count and value is not None:
                cell += f" (n = {stats[arm][count]})"
            cells.append(cell)
        return (f"<tr><td>{name}</td><td>{cells[0]}</td><td>{cells[1]}</td>"
                f"<td>{change(stats['FUSION'][key], stats['SPARK'][key])}</td></tr>")

    when = ""
    if result.get("started") and result.get("finished"):
        when = (f"<p>{iso(parse_time(result['started']))[:16].replace('T', ' ')} to "
                f"{iso(parse_time(result['finished']))[:16].replace('T', ' ')} IST</p>")
    return f"""{when}<table>
<tr><th>Setting</th><th>Value</th></tr>
<tr><td>Scale factor</td><td>{f"SF {sf}" if sf else "not available"}</td></tr>
<tr><td>Fusion Lite cron</td><td>{setting("fusion.minor.cron")}</td></tr>
<tr><td>Fusion Medium cron</td><td>{setting("fusion.major.cron")}</td></tr>
<tr><td>Fusion Full cron</td><td>{setting("fusion.full.cron")}</td></tr>
<tr><td>Spark <code>rewrite_data_files</code> cron</td><td>{setting("compaction.spark.cron")}</td></tr>
<tr><td>Ingestion / Q1 cron</td><td>{setting("ingestion.cron")} / {setting("query.cron")}</td></tr>
</table>
<table>
<tr><th>Metric</th><th>Fusion</th><th>Spark</th><th>Change = (Fusion &minus; Spark) / Spark</th></tr>
{row("Mean compaction duration, s", "mean", 1, "n")}
{row("Total compaction duration, s", "total", 1)}
{row("Total compaction vcore-seconds", "cores", 1)}
{row("Mean Q1 latency, s", "q1", 2, "q")}
<tr><td>Failed Q1 queries (left out of the mean)</td><td>{failed_queries(run, "FUSION")}</td><td>{failed_queries(run, "SPARK")}</td><td></td></tr>
</table>"""


def json_file(path):
    return json.loads(path.read_text()) if path.exists() else None


def health(run):
    """Plotly traces and score limits of each arm's health score, from health-<ARM>.json.

    Fusion checks a table's health at its snapshots; points before the run started (S0's, or an
    earlier run's table of the same name) are left out. A compaction's commit is a larger marker.
    """
    result = json_file(run / "result.json") or {}
    started = parse_time(result["started"]) if result.get("started") else 0
    out, limits = [], None
    for arm in ARMS:
        history = json_file(run / f"health-{arm}.json")
        if not history:
            continue
        limits = limits or (history.get("rules") or {}).get("SCORE")
        points = [p for p in history.get("points") or [] if p["ts"] >= started]
        text = []
        for p in points:
            checks = ", ".join(f"{k} {v}" for k, v in (p.get("checks") or {}).items() if v is not None)
            run_text = f"<br>{p['run']['type']} run {p['run']['processId']}" if p.get("run") else ""
            text.append(f"{p['operation']} by {p['producer']}{run_text}<br>{checks}")
        out.append({
            "type": "scatter", "mode": "lines+markers", "name": f"{arm} health score",
            "x": [iso(p["ts"]) for p in points], "y": [p["score"] for p in points], "text": text,
            "line": {"color": LINE_COLOURS[arm], "shape": "hv"},
            "marker": {"size": [9 if p.get("run") else 4 for p in points], "color": LINE_COLOURS[arm]},
            "hovertemplate": "%{x}<br>score %{y}<br>%{text}<extra>" + arm + "</extra>",
        })
    return out, limits


def compaction_table(run):
    """HTML table of what each compaction did, from snapshots-<ARM>.json and processes-FUSION.json.

    A compaction's commits are the snapshots between its start and 60 s after its end that are not
    ingestion (no pf-bm.set in the summary); "before" is the snapshot before the first of them.
    """
    processes = {p.get("startTime"): p.get("summary") or {}
                 for p in json_file(run / "processes-FUSION.json") or []}
    body = []
    for arm in ARMS:
        snapshots = sorted(json_file(run / f"snapshots-{arm}.json") or [], key=lambda s: s["timestamp-ms"])
        if not snapshots:
            continue
        for r in rows(run / f"commits-{arm}.csv"):
            if not r["start"]:
                continue
            start, end = parse_time(r["start"]), parse_time(r["time"])
            commits = [s for s in snapshots if start <= s["timestamp-ms"] <= end + 60_000
                       and "pf-bm.set" not in s["summary"]]
            first = commits[0]["timestamp-ms"] if commits else end
            earlier = [s for s in snapshots if s["timestamp-ms"] < min(first, start)]
            before = earlier[-1]["summary"] if earlier else {}

            def total(key):
                return sum(int(s["summary"].get(key, 0) or 0) for s in commits)

            def of(summary, key):
                return int(summary.get(key, 0) or 0)

            cells = [arm.capitalize(), r["type"], iso(start)[11:16], f"{(end - start) / 1000:.1f}", r["detail"],
                     of(before, "total-data-files"), of(before, "total-delete-files")]
            if not commits:
                cells += ["no commit"] + [""] * 8
            else:
                after = commits[-1]["summary"]
                fusion = processes.get(int(start)) if arm == "FUSION" else None
                read_only = (f"{of(fusion, 'input-data-files(read-only)')} / "
                             f"{of(fusion, 'input-data-size(read-only)') / 1e9:.2f}") if fusion else "-"
                cells += [total("deleted-data-files"), f"{total('removed-files-size') / 1e9:.2f}", read_only,
                          total("added-data-files"), total("removed-delete-files"), total("added-delete-files"),
                          of(after, "total-data-files"), of(after, "total-delete-files")]
            body.append("<tr>" + "".join(f"<td>{c}</td>" for c in cells) + "</tr>")
    if not body:
        return "<p>What each compaction did: not available (no snapshots-&lt;ARM&gt;.json in the run).</p>"
    head = ["Arm", "Type", "Start (IST)", "Duration s", "Status", "Data files before",
            "Delete files before", "Data files rewritten", "GB removed (data + delete files)",
            "Files / GB read only", "Data files written", "Delete files removed", "Delete files added",
            "Data files after", "Delete files after"]
    return ("<h3>What each compaction did</h3>\n<p>From the tables' snapshot summaries; Fusion's read-only "
            "files (read in full to turn equality deletes into position deletes, not rewritten) from its "
            "process summaries.</p>\n<table>\n<tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr>\n"
            + "\n".join(body) + "\n</table>")


def vcore_traces(arm, by_type):
    return [{
        "type": "scatter", "mode": "markers", "name": f"{arm} {kind}",
        "x": [iso(t) for t, _, _ in marks], "y": [y for _, y, _ in marks],
        "text": [text for _, _, text in marks],
        "marker": {"symbol": "circle" if arm == "FUSION" else "diamond", "size": 9,
                   "color": TYPE_COLOURS[arm].get(kind, OTHER_COLOUR)},
        "hovertemplate": "%{x}<br>%{y:.1f} vcore-s<br>%{text}<extra>" + arm + "</extra>",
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
    return datetime.fromtimestamp(ms / 1000, IST).isoformat(timespec="seconds")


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
    args = sys.argv[1:]
    sf = None
    if len(args) == 3 and args[1] == "--sf":
        sf = args[2]
    elif len(args) != 1:
        sys.exit("usage: plot.py <run-dir> [--sf N]")
    run = Path(args[0])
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
        "title": "Q1 latency, both arms", "xaxis": {"title": "time (IST)", "rangeslider": {}},
        "yaxis": axis, "hovermode": "closest", "height": 600,
    }
    stacked_layout = {
        "title": "Q1 latency per arm (top FUSION, bottom SPARK)", "height": 800,
        "grid": {"rows": 2, "columns": 1, "pattern": "independent"}, "hovermode": "closest",
        "xaxis": {"title": "time (IST)"}, "yaxis": dict(axis, domain=[0.55, 1]),
        "yaxis2": dict(axis, domain=[0, 0.45]), "xaxis2": {"matches": "x"},
    }
    vcore = [trace for arm in ARMS for trace in vcore_traces(arm, vcores(run, arm))]
    vcore_layout = {
        "title": "Compaction vcore-seconds per run (FUSION circles, SPARK diamonds)",
        "xaxis": {"title": "time (IST)"}, "yaxis": {"title": "vcore-seconds", "rangemode": "tozero"},
        "hovermode": "closest", "height": 500,
    }
    health_traces, score_limits = health(run)
    health_layout = {
        "title": "Health score per checked snapshot (larger markers: compaction commits)",
        "xaxis": {"title": "time (IST)"}, "yaxis": {"title": "health score", "range": [0, 105]},
        "hovermode": "closest", "height": 500,
        # Fusion's tiers: Warning below warningLimit, Critical below criticalLimit
        "shapes": [{"type": "line", "xref": "paper", "x0": 0, "x1": 1, "y0": y, "y1": y,
                    "line": {"color": colour, "dash": "dash", "width": 1}}
                   for y, colour in (((score_limits or {}).get("warningLimit"), "#ff7f0e"),
                                     ((score_limits or {}).get("criticalLimit"), "#d62728"))
                   if y is not None],
    }
    health_div = ('<div id="health"></div>' if health_traces
                  else "<p>Health score: not available (no health-&lt;ARM&gt;.json in the run).</p>")
    page = f"""<!doctype html>
<html><head><meta charset="utf-8"><title>pf-bm {run.name}</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>table {{ border-collapse: collapse; margin: 8px 0 16px; }}
th, td {{ border: 1px solid #ccc; padding: 4px 8px; text-align: left; }}</style></head>
<body style="font-family: sans-serif">
<h2>pf-bm run {run.name}</h2>
{summary(run, sf)}
<p>Drag to zoom, double-click to reset, click a legend entry to hide it. Crosses are commits;
the dotted line joins each to the latency line at its time.</p>
<div id="combined"></div><div id="stacked"></div><div id="vcores"></div>{health_div}
<script>
Plotly.newPlot("combined", {json.dumps(combined)}, {json.dumps(combined_layout)});
Plotly.newPlot("stacked", {json.dumps(stacked)}, {json.dumps(stacked_layout)});
Plotly.newPlot("vcores", {json.dumps(vcore)}, {json.dumps(vcore_layout)});
if (document.getElementById("health")) Plotly.newPlot("health", {json.dumps(health_traces)}, {json.dumps(health_layout)});
</script>
{compaction_table(run)}
</body></html>
"""
    out = run / "report.html"
    out.write_text(page)
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
