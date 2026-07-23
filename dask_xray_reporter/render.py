"""Render harvested telemetry + findings into a single self-contained
HTML file (no CDN, no JS required) and a plain-text executive summary.
"""
from __future__ import annotations

import datetime as _dt
import html as _html
from .analyzer import summarize, GiB

_SEV_LABEL = {"high": "Fix first", "medium": "Worth tuning", "info": "Note"}
_SEV_COLOR = {"high": "#B3261E", "medium": "#B26A00", "info": "#2F6B4F"}


def _fmt_dur(sec: float) -> str:
    if sec < 90:
        return f"{sec:.0f}s"
    m, s = divmod(int(sec), 60)
    if m < 90:
        return f"{m}m {s:02d}s"
    h, m = divmod(m, 60)
    return f"{h}h {m:02d}m"


def _fmt_bytes(b: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(b) < 1024 or unit == "TiB":
            return f"{b:.1f} {unit}" if unit != "B" else f"{int(b)} B"
        b /= 1024
    return f"{b:.1f} TiB"


def _sparkline(values, width=560, height=64, unit="", color="#1C3F94") -> str:
    vals = [v for v in values if v is not None]
    if len(vals) < 2:
        return "<div class='nodata'>not enough samples</div>"
    lo, hi = min(vals), max(vals)
    span = (hi - lo) or 1.0
    n = len(values)
    pts, last = [], None
    for i, v in enumerate(values):
        if v is None:
            v = last if last is not None else lo
        last = v
        x = i * (width - 8) / max(n - 1, 1) + 4
        y = height - 6 - (v - lo) / span * (height - 12)
        pts.append(f"{x:.1f},{y:.1f}")
    return (
        f"<svg viewBox='0 0 {width} {height}' class='spark' role='img'>"
        f"<polyline points='{' '.join(pts)}' fill='none' stroke='{color}' "
        f"stroke-width='1.8'/>"
        f"</svg>"
        f"<div class='sparkrange'>min {lo:,.1f}{unit} · max {hi:,.1f}{unit}</div>"
    )


def _activity_bars(activity: dict) -> str:
    total = sum(activity.values())
    if total <= 0:
        return "<div class='nodata'>no fine performance metrics recorded</div>"
    rows = []
    for name, secs in sorted(activity.items(), key=lambda kv: -kv[1])[:8]:
        pct = 100 * secs / total
        rows.append(
            "<div class='bar-row'>"
            f"<span class='bar-name'>{_html.escape(name)}</span>"
            f"<span class='bar-track'><span class='bar-fill' "
            f"style='width:{pct:.1f}%'></span></span>"
            f"<span class='bar-val'>{_fmt_dur(secs)} · {pct:.0f}%</span></div>"
        )
    return "".join(rows)


def _system_section(data: dict) -> str:
    inv = data.get("inventory") or {}
    workers = inv.get("workers") or []
    sched = inv.get("scheduler") or {}
    if not workers:
        return "<div class='nodata'>no worker inventory recorded</div>"
    # aggregate identical hardware shapes so large clusters stay readable
    shapes: dict[tuple, dict] = {}
    for w in workers:
        key = (w.get("nthreads"), w.get("memory_limit"),
               bool(w.get("has_gpu") or w.get("gpu_name")), w.get("gpu_name"))
        e = shapes.setdefault(key, {"count": 0, "hosts": set()})
        e["count"] += 1
        e["hosts"].add(w.get("host", "?"))
    total_threads = sum(w.get("nthreads", 0) for w in workers)
    total_mem = sum(w.get("memory_limit", 0) for w in workers)
    n_gpu = sum(1 for w in workers if w.get("has_gpu") or w.get("gpu_name"))
    summary = (f"{len(workers)} worker(s) · {total_threads} threads · "
               f"{_fmt_bytes(total_mem)} memory limit"
               + (f" · {n_gpu} GPU worker(s)" if n_gpu else "")
               + f" · Python {_html.escape(str(sched.get('python', '?')))}"
               + f" · {_html.escape(str(sched.get('platform', '')))}")
    rows = ["<table><thead><tr><th>Workers</th><th>Threads each</th>"
            "<th>Memory limit each</th><th>GPU</th><th>Hosts</th></tr></thead><tbody>"]
    for (nth, mem, has_gpu, gname), e in sorted(shapes.items(),
                                                key=lambda kv: -kv[1]["count"]):
        gpu_txt = (_html.escape(gname) if gname
                   else ("yes" if has_gpu else "—"))
        gm = next((w.get("gpu_memory_total") for w in workers
                   if w.get("gpu_name") == gname and gname), None)
        if gm:
            gpu_txt += f" ({_fmt_bytes(gm)})"
        rows.append(f"<tr><td>{e['count']}×</td><td>{nth}</td>"
                    f"<td>{_fmt_bytes(mem or 0)}</td><td>{gpu_txt}</td>"
                    f"<td>{len(e['hosts'])}</td></tr>")
    rows.append("</tbody></table>")
    return f"<p class='sysline'>{summary}</p>" + "".join(rows)


def _tg_table(task_groups: list[dict]) -> str:
    tgs = sorted(task_groups, key=lambda t: -t["duration"])[:15]
    if not tgs:
        return "<div class='nodata'>no task groups recorded</div>"
    out = ["<table><thead><tr><th>Task group</th><th>Tasks</th><th>Errors</th>"
           "<th>Total time</th><th>Data</th></tr></thead><tbody>"]
    for t in tgs:
        states = t.get("states", {})
        n = sum(states.values())
        out.append(
            f"<tr><td class='mono'>{_html.escape(str(t['name']))}</td>"
            f"<td>{n:,}</td><td>{states.get('erred', 0):,}</td>"
            f"<td>{_fmt_dur(t['duration'])}</td>"
            f"<td>{_fmt_bytes(t['nbytes_total'])}</td></tr>"
        )
    out.append("</tbody></table>")
    return "".join(out)


def render_text(data: dict, findings: list[dict]) -> str:
    s = summarize(data)
    inv = data.get("inventory") or {}
    ws = inv.get("workers") or []
    sysline = (f"System: {len(ws)} workers, "
               f"{sum(w.get('nthreads', 0) for w in ws)} threads, "
               f"{_fmt_bytes(sum(w.get('memory_limit', 0) for w in ws))} mem limit, "
               f"{sum(1 for w in ws if w.get('has_gpu') or w.get('gpu_name'))} GPU workers")
    lines = [
        "DASK X-RAY REPORT",
        sysline,
        f"Wall time {_fmt_dur(s['wall_seconds'])} · "
        f"{s['n_tasks_completed']:,} tasks · {s['max_workers']} workers · "
        f"occupancy {100*s['occupancy']:.0f}%"
        + (f" · GPU util {s['gpu_util_mean']:.0f}%" if s["gpu_util_mean"] is not None else ""),
        "",
        "FINDINGS:",
    ]
    for i, f in enumerate(findings, 1):
        lines += [f"{i}. [{f['severity'].upper()}] {f['title']}",
                  f"   {f['evidence']}",
                  f"   -> {f['recommendation']}", ""]
    return "\n".join(lines)


def render_html(data: dict, findings: list[dict]) -> str:
    s = summarize(data)
    samples = data.get("samples", [])
    meta = data["meta"]
    when = _dt.datetime.fromtimestamp(meta["flushed_at"]).strftime("%Y-%m-%d %H:%M")

    cards = "".join(
        f"<div class='card'><div class='card-v'>{v}</div>"
        f"<div class='card-k'>{k}</div></div>"
        for k, v in [
            ("wall time", _fmt_dur(s["wall_seconds"])),
            ("tasks completed", f"{s['n_tasks_completed']:,}"),
            ("workers (peak)", f"{s['max_workers']}"),
            ("mean occupancy", f"{100*s['occupancy']:.0f}%"),
            ("peak memory", _fmt_bytes(s["peak_memory"])),
            ("spilled to disk", _fmt_bytes(s["peak_spilled_disk"])),
        ] + ([("mean GPU util", f"{s['gpu_util_mean']:.0f}%")]
             if s["gpu_util_mean"] is not None else [])
    )

    findings_html = "".join(
        f"<div class='finding' style='border-left-color:{_SEV_COLOR[f['severity']]}'>"
        f"<div class='sev' style='color:{_SEV_COLOR[f['severity']]}'>"
        f"{_SEV_LABEL[f['severity']]}</div>"
        f"<h3>{_html.escape(f['title'])}</h3>"
        f"<p class='ev'>{_html.escape(f['evidence'])}</p>"
        f"<p class='rec'>{_html.escape(f['recommendation'])}</p></div>"
        for f in findings
    )

    occ_spark = _sparkline([100 * x["occupancy_frac"] for x in samples], unit="%")
    mem_spark = _sparkline([x["memory"] / GiB for x in samples], unit=" GiB",
                           color="#6B3FA0")
    gpu_spark = ""
    if s["gpu_present"]:
        gpu_spark = ("<h2>GPU utilization</h2>"
                     + _sparkline([x.get("gpu_util_mean") for x in samples],
                                  unit="%", color="#0F7B6C"))

    return f"""<!doctype html><html lang='en'><head><meta charset='utf-8'>
<meta name='viewport' content='width=device-width,initial-scale=1'>
<title>Dask X-Ray · {when}</title>
<style>
:root {{ --ink:#17202A; --paper:#FBFBF8; --line:#D8D9D2; --accent:#1C3F94; }}
* {{ box-sizing:border-box }}
body {{ margin:0; background:var(--paper); color:var(--ink);
  font:15px/1.55 "Avenir Next","Segoe UI",system-ui,sans-serif }}
main {{ max-width:880px; margin:0 auto; padding:32px 20px 64px }}
header h1 {{ font-size:30px; letter-spacing:-.01em; margin:0 }}
header .sub {{ color:#5B6470; font-family:ui-monospace,Menlo,monospace;
  font-size:12.5px; margin-top:6px }}
h2 {{ font-size:14px; text-transform:uppercase; letter-spacing:.09em;
  color:#5B6470; border-bottom:1px solid var(--line);
  padding-bottom:6px; margin:36px 0 14px }}
.cards {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(130px,1fr));
  gap:10px; margin-top:22px }}
.card {{ border:1px solid var(--line); background:#fff; padding:12px 14px }}
.card-v {{ font-size:21px; font-weight:600; font-variant-numeric:tabular-nums }}
.card-k {{ font-size:11.5px; color:#5B6470; text-transform:uppercase;
  letter-spacing:.06em; margin-top:2px }}
.finding {{ background:#fff; border:1px solid var(--line);
  border-left:4px solid; padding:14px 16px; margin:0 0 12px }}
.finding h3 {{ margin:2px 0 6px; font-size:16.5px }}
.sev {{ font-size:11px; font-weight:700; text-transform:uppercase;
  letter-spacing:.09em }}
.ev {{ margin:0 0 6px; color:#3A4450 }}
.rec {{ margin:0; }}
.rec::before {{ content:"→ "; color:var(--accent); font-weight:700 }}
.spark {{ width:100%; height:64px; background:#fff; border:1px solid var(--line) }}
.sparkrange {{ font-size:11.5px; color:#5B6470;
  font-family:ui-monospace,Menlo,monospace; margin:4px 0 8px }}
.bar-row {{ display:flex; align-items:center; gap:10px; margin:5px 0 }}
.bar-name {{ flex:0 0 150px; font-family:ui-monospace,Menlo,monospace;
  font-size:12.5px }}
.bar-track {{ flex:1; height:12px; background:#EDEEE8; }}
.bar-fill {{ display:block; height:100%; background:var(--accent) }}
.bar-val {{ flex:0 0 120px; text-align:right; font-size:12.5px;
  font-variant-numeric:tabular-nums }}
table {{ width:100%; border-collapse:collapse; background:#fff;
  border:1px solid var(--line); font-size:13.5px }}
th,td {{ padding:7px 10px; text-align:right; border-bottom:1px solid var(--line) }}
th:first-child,td:first-child {{ text-align:left }}
th {{ font-size:11px; text-transform:uppercase; letter-spacing:.07em;
  color:#5B6470 }}
.mono {{ font-family:ui-monospace,Menlo,monospace; font-size:12.5px }}
.nodata {{ color:#5B6470; font-style:italic }}
.sysline {{ font-size:13.5px; color:#3A4450; margin:0 0 10px }}
footer {{ margin-top:40px; color:#5B6470; font-size:12px }}
</style></head><body><main>
<header>
  <h1>Dask X-Ray report</h1>
  <div class='sub'>{_html.escape(meta['scheduler_address'])} · dask
  {_html.escape(meta['dask_version'])} · {when}</div>
</header>
<div class='cards'>{cards}</div>
<h2>System resources available</h2>
{_system_section(data)}
<h2>Findings &amp; recommendations</h2>
{findings_html}
<h2>Where the time went</h2>
{_activity_bars(s['activity_seconds'])}
<h2>Thread occupancy over the run (%)</h2>
{occ_spark}
<h2>Cluster memory (GiB)</h2>
{mem_spark}
{gpu_spark}
<h2>Heaviest task groups</h2>
{_tg_table(data.get('task_groups', []))}
<footer>Generated automatically by dask-xray-reporter. Sampling interval and
delivery are configured via XRAY_* environment variables.</footer>
</main></body></html>"""
