"""Rules engine: turns harvested telemetry into plain-English findings.

Each finding: {severity: high|medium|info, title, evidence, recommendation}
Severity ordering drives report layout (worst first).
"""
from __future__ import annotations

import os
from collections import defaultdict

GiB = 1024 ** 3
_SEV_ORDER = {"high": 0, "medium": 1, "info": 2}


def _min_wall_s() -> float:
    # read at call time so notebook/env changes after import still apply
    return float(os.environ.get("DASKLENS_MIN_WALL_S", "120"))


def _mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def summarize(data: dict) -> dict:
    """Derived aggregates shared by analyzer and renderer."""
    samples = data.get("samples", [])
    occ = _mean([s["occupancy_frac"] for s in samples]) or 0.0
    peak_mem = max((s["memory"] for s in samples), default=0)
    peak_spill = max((s["spilled_disk"] for s in samples), default=0)
    gpu_utils = [s["gpu_util_mean"] for s in samples if s.get("gpu_util_mean") is not None]
    gils = [s.get("gil_contention_mean") for s in samples
            if s.get("gil_contention_mean") is not None]
    max_workers = max((s["n_workers"] for s in samples), default=0)
    max_threads = max((s["total_threads"] for s in samples), default=0)

    # activity time breakdown, preferring fine performance metrics
    activity = defaultdict(float)
    for row in data.get("fine_metrics", []):
        k = row["key"]
        # ("execute", <prefix>, <activity>, "seconds") and
        # ("gather-dep"|"get-data", <activity>, "seconds")
        if len(k) >= 2 and k[-1] == "seconds":
            context, act = k[0], k[-2]
            if context == "execute":
                activity[act] += row["value"]
            elif context in ("gather-dep", "get-data"):
                activity["network-transfer"] += row["value"]
    if not activity:  # fallback for older dask: TaskGroup.all_durations
        for tg in data.get("task_groups", []):
            for act, secs in tg.get("all_durations", {}).items():
                activity[act] += secs

    n_done = data.get("n_tasks_completed", 0)
    total_task_secs = sum(tg["duration"] for tg in data.get("task_groups", []))
    avg_task_s = (total_task_secs / n_done) if n_done else None
    wall = data["meta"]["flushed_at"] - data["meta"]["started_at"]

    return {
        "wall_seconds": wall,
        "occupancy": occ,
        "peak_memory": peak_mem,
        "peak_spilled_disk": peak_spill,
        "gpu_present": bool(gpu_utils),
        "gpu_util_mean": _mean(gpu_utils),
        "gil_contention_mean": _mean(gils),
        "max_workers": max_workers,
        "max_threads": max_threads,
        "activity_seconds": dict(activity),
        "n_tasks_completed": n_done,
        "avg_task_seconds": avg_task_s,
        "n_erred": sum(data.get("erred_by_prefix", {}).values()),
    }


def analyze(data: dict) -> list[dict]:
    s = summarize(data)
    f: list[dict] = []
    act = s["activity_seconds"]
    compute = act.get("thread-cpu", 0.0) + act.get("executor", 0.0)
    noncpu = act.get("thread-noncpu", 0.0)
    transfer = act.get("network-transfer", 0.0) + act.get("transfer", 0.0)
    ser = act.get("serialize", 0.0) + act.get("deserialize", 0.0) + act.get("compress", 0.0) \
        + act.get("decompress", 0.0)
    disk = act.get("disk-read", 0.0) + act.get("disk-write", 0.0)
    busy = compute + noncpu + transfer + ser + disk

    if s["n_erred"]:
        top = sorted(data["erred_by_prefix"].items(), key=lambda kv: -kv[1])[:3]
        f.append(dict(
            severity="high", title=f"{s['n_erred']} task(s) failed",
            evidence="Most-failing task prefixes: "
                     + ", ".join(f"{k} ({v})" for k, v in top),
            recommendation="Inspect exceptions for these prefixes first; failed "
                           "branches often force recomputation and inflate runtime.",
        ))

    if s["peak_spilled_disk"] > 0:
        f.append(dict(
            severity="high",
            title=f"Workers spilled {s['peak_spilled_disk']/GiB:.1f} GiB to disk",
            evidence=f"Peak spill observed alongside peak cluster RSS of "
                     f"{s['peak_memory']/GiB:.1f} GiB.",
            recommendation="Memory pressure is throttling you. Use larger workers "
                           "or smaller partitions (target ~100-500 MB each), and set "
                           "MALLOC_TRIM_THRESHOLD_=65536 in worker env if unmanaged "
                           "memory dominates.",
        ))

    if busy > 0 and transfer > 0.5 * max(compute, 1e-9):
        f.append(dict(
            severity="high",
            title="Network transfer rivals compute time",
            evidence=f"~{transfer:,.0f}s moving data vs ~{compute:,.0f}s of CPU compute.",
            recommendation="Workload is shuffle/transfer-bound: repartition before "
                           "wide ops, enable the p2p shuffle "
                           "(dask.config shuffle='p2p'), reduce split_out, and keep "
                           "joins on pre-partitioned keys.",
        ))

    if s["avg_task_seconds"] is not None and s["avg_task_seconds"] < 0.01 \
            and s["n_tasks_completed"] > 1000:
        f.append(dict(
            severity="medium",
            title="Tasks are tiny (avg "
                  + (f"{s['avg_task_seconds']*1000:.1f} ms)"
                     if s['avg_task_seconds'] >= 0.0001 else "<0.1 ms)"),
            evidence=f"{s['n_tasks_completed']:,} tasks completed; scheduler overhead "
                     "(~<1 ms/task) is a large fraction of each task.",
            recommendation="Partitions are too small. Repartition to fewer, larger "
                           "chunks (aim ≥ 100 ms per task) or increase blocksize at "
                           "read time.",
        ))

    if s["occupancy"] < 0.5 and s["wall_seconds"] > _min_wall_s():
        f.append(dict(
            severity="medium",
            title=f"Cluster idle {100*(1-s['occupancy']):.0f}% of the time",
            evidence=f"Mean thread occupancy {100*s['occupancy']:.0f}% across "
                     f"{s['max_workers']} workers / {s['max_threads']} threads.",
            recommendation="Either shrink the cluster (cost) or raise parallelism: "
                           "aim for npartitions ≥ 2-4× total threads, and check for "
                           "long single-threaded driver phases between submits.",
        ))

    gil = s.get("gil_contention_mean")
    if gil is not None and gil > 0.25:
        f.append(dict(
            severity="medium",
            title=f"High GIL contention ({100*gil:.0f}% of the time)",
            evidence="Measured directly via the GIL monitor across workers.",
            recommendation="Pure-Python-heavy tasks are serializing on the GIL: "
                           "run more worker processes with fewer threads each "
                           "(e.g. nthreads=1-2), or vectorize hot loops.",
        ))
    elif busy > 0 and noncpu > 1.5 * compute and noncpu > 0.25 * busy:
        # Without the GIL monitor this is ambiguous: could be GIL contention,
        # blocking I/O, or perfectly normal memory-bandwidth-bound numerics.
        f.append(dict(
            severity="info",
            title="Busy time is mostly non-CPU thread time",
            evidence=f"~{noncpu:,.0f}s in-thread non-CPU vs ~{compute:,.0f}s CPU. "
                     "This is normal for memory-bandwidth-bound numeric code.",
            recommendation="If tasks are pure-Python-heavy, enable the GIL monitor "
                           "(distributed.admin.system-monitor.gil.enabled + "
                           "gilknocker) for a definitive contention signal.",
        ))

    if busy > 0 and ser > 0.2 * busy:
        f.append(dict(
            severity="medium",
            title="Heavy (de)serialization/compression overhead",
            evidence=f"~{ser:,.0f}s ({100*ser/busy:.0f}% of busy time) spent "
                     "serializing, deserializing, or compressing data.",
            recommendation="Avoid shipping large Python objects between tasks; keep "
                           "data in arrow/cudf/numpy forms, scatter large shared "
                           "inputs once, and avoid lambda closures over big objects.",
        ))

    if s["gpu_present"] and s["gpu_util_mean"] is not None and s["gpu_util_mean"] < 40:
        f.append(dict(
            severity="medium",
            title=f"GPUs mostly idle (mean {s['gpu_util_mean']:.0f}% SM utilization)",
            evidence="GPU workers detected but device utilization stayed low.",
            recommendation="Feed the GPUs: larger partitions/batches, enable an RMM "
                           "pool (rmm.reinitialize(pool_allocator=True)), and check "
                           "for host<->device copy churn in the pipeline.",
        ))

    if not f:
        f.append(dict(
            severity="info", title="No significant bottlenecks detected",
            evidence=f"Occupancy {100*s['occupancy']:.0f}%, no spill, "
                     f"no failed tasks, transfer well below compute.",
            recommendation="This run looks healthy. Compare against future reports "
                           "to catch regressions.",
        ))

    f.sort(key=lambda x: _SEV_ORDER.get(x["severity"], 9))
    return f
