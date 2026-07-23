"""XRayReporter: a passive SchedulerPlugin that records cluster telemetry
and produces a human-readable post-run report.

Zero user-code changes: activated via distributed preload (see
preload_scheduler.py). All collection is scheduler-local and cheap:
- a PeriodicCallback samples worker heartbeat metrics every N seconds
- lifecycle hooks record worker/client churn and task errors
- at flush time we harvest Dask's own aggregates (task_groups and
  cumulative_worker_metrics a.k.a. "fine performance metrics")
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from collections import defaultdict

from distributed.diagnostics.plugin import SchedulerPlugin
from tornado.ioloop import PeriodicCallback

try:  # key_split moved around across dask versions
    from dask.utils import key_split
except ImportError:  # pragma: no cover
    from dask.base import key_split  # type: ignore

log = logging.getLogger("dask_xray_reporter")

# NB: env vars are read at *use* time, not import time, so that setting them
# after importing the package (e.g. in a notebook cell) still takes effect.
def _sample_interval_ms() -> int:
    return int(os.environ.get("XRAY_SAMPLE_INTERVAL_MS", "5000"))


def _flush_grace_s() -> float:
    return float(os.environ.get("XRAY_FLUSH_GRACE_S", "20"))


def _real_clients(scheduler) -> list[str]:
    return [c for c in scheduler.clients if not str(c).startswith("fire-and-forget")]


class XRayReporter(SchedulerPlugin):
    name = "xray-reporter"
    idempotent = True

    def __init__(self, scheduler):
        self.scheduler = scheduler
        self.started_at = time.time()
        self.samples: list[dict] = []                    # cluster-level time series
        self.worker_samples: dict[str, list] = defaultdict(list)
        self.worker_events: list[tuple] = []             # (ts, event, addr)
        self.erred_by_prefix: dict[str, int] = defaultdict(int)
        self.n_transitions_to_memory = 0
        self.last_activity = time.time()
        self._pc: PeriodicCallback | None = None
        self._flushing = False
        self._flushed_once = False
        self.tg_snapshot: dict[str, dict] = {}
        self.worker_inventory: dict[str, dict] = {}

    # ------------------------------------------------------------ lifecycle
    async def start(self, scheduler):
        interval = _sample_interval_ms()
        self._pc = PeriodicCallback(self._sample, interval)
        self._pc.start()
        log.info("xray-reporter started (sample interval %sms)", interval)

    async def before_close(self):
        # graceful scheduler shutdown (Dataproc job end / cluster delete)
        await self.flush(reason="scheduler-close")

    # ------------------------------------------------------------ hooks
    def add_worker(self, scheduler=None, worker=None, **kwargs):
        self.worker_events.append((time.time(), "add", worker))

    def remove_worker(self, scheduler=None, worker=None, **kwargs):
        self.worker_events.append((time.time(), "remove", worker))

    def transition(self, key, start, finish, *args, **kwargs):
        if finish == "memory":
            self.n_transitions_to_memory += 1
            self.last_activity = time.time()
        elif finish == "erred":
            try:
                self.erred_by_prefix[key_split(key)] += 1
            except Exception:
                self.erred_by_prefix["<unknown>"] += 1

    def remove_client(self, scheduler=None, client=None, **kwargs):
        if not _real_clients(self.scheduler):
            # last client left; flush after a grace window unless a new
            # client shows up (common in per-job ephemeral clusters where
            # teardown may be a hard kill).
            loop = asyncio.get_event_loop()
            loop.call_later(_flush_grace_s(), self._flush_if_still_idle)

    def _flush_if_still_idle(self):
        if not _real_clients(self.scheduler):
            asyncio.ensure_future(self.flush(reason="last-client-disconnect"))

    # ------------------------------------------------------------ sampling
    def _sample(self):
        s = self.scheduler
        now = time.time()
        total_threads, processing, mem, spilled_disk = 0, 0, 0, 0
        gpu_utils, gpu_mem, gils = [], [], []
        for addr, ws in list(s.workers.items()):
            m = ws.metrics or {}
            if addr not in self.worker_inventory:
                extra_gpu = (getattr(ws, "extra", None) or {}).get("gpu") or {}
                self.worker_inventory[addr] = {
                    "name": str(getattr(ws, "name", addr)),
                    "host": getattr(ws, "host", "?"),
                    "nthreads": getattr(ws, "nthreads", 0) or 0,
                    "memory_limit": int(getattr(ws, "memory_limit", 0) or 0),
                    "gpu_name": extra_gpu.get("name"),
                    "gpu_memory_total": extra_gpu.get("memory-total"),
                    "has_gpu": False,
                }
            nthreads = getattr(ws, "nthreads", 0) or 0
            total_threads += nthreads
            nproc = len(getattr(ws, "processing", ()) or ())
            processing += min(nproc, nthreads) if nthreads else nproc
            w_mem = m.get("memory", 0) or 0
            mem += w_mem
            sp = m.get("spilled_bytes") or m.get("spilled_nbytes") or {}
            w_spill = sp.get("disk", 0) if isinstance(sp, dict) else 0
            spilled_disk += w_spill
            g = m.get("gil_contention")
            if g is not None:
                gils.append(g)
            gpu = m.get("gpu") or {}
            g_util = gpu.get("utilization", m.get("gpu_utilization"))
            if "memory-used" not in gpu and m.get("gpu_memory_used") is not None:
                gpu = {"memory-used": m.get("gpu_memory_used")}
            if g_util is not None:
                gpu_utils.append(g_util)
                gpu_mem.append(gpu.get("memory-used", 0))
                self.worker_inventory[addr]["has_gpu"] = True
            self.worker_samples[addr].append(
                {"ts": now, "cpu": m.get("cpu", 0), "memory": w_mem,
                 "spilled_disk": w_spill,
                 "event_loop_interval": m.get("event_loop_interval"),
                 "gpu_util": g_util}
            )
        self.samples.append({
            "ts": now,
            "n_workers": len(s.workers),
            "total_threads": total_threads,
            "busy_threads": processing,
            "occupancy_frac": (processing / total_threads) if total_threads else 0.0,
            "memory": mem,
            "spilled_disk": spilled_disk,
            "gpu_util_mean": (sum(gpu_utils) / len(gpu_utils)) if gpu_utils else None,
            "gpu_mem_total": sum(gpu_mem) if gpu_mem else None,
            "gil_contention_mean": (sum(gils) / len(gils)) if gils else None,
        })
        self._snapshot_task_groups()

    def _snapshot_task_groups(self):
        for name, tg in list(getattr(self.scheduler, "task_groups", {}).items()):
            try:
                self.tg_snapshot[str(name)] = {
                    "name": str(name),
                    "states": dict(getattr(tg, "states", {}) or {}),
                    "duration": float(getattr(tg, "duration", 0.0) or 0.0),
                    "nbytes_total": int(getattr(tg, "nbytes_total", 0) or 0),
                    "all_durations": {k: float(v) for k, v in
                                      dict(getattr(tg, "all_durations", {}) or {}).items()},
                }
            except Exception:
                continue

    # ------------------------------------------------------------ harvest
    def _harvest(self) -> dict:
        s = self.scheduler
        self._snapshot_task_groups()  # catch anything alive right now
        task_groups = list(self.tg_snapshot.values())
        fine = []
        for k, v in dict(getattr(s, "cumulative_worker_metrics", {}) or {}).items():
            try:
                fine.append({"key": [str(p) for p in (k if isinstance(k, tuple) else (k,))],
                             "value": float(v)})
            except Exception:
                continue
        return {
            "meta": {
                "scheduler_address": getattr(s, "address", "?"),
                "started_at": self.started_at,
                "flushed_at": time.time(),
                "dask_version": _dask_version(),
            },
            "samples": self.samples,
            "worker_samples": {k: v for k, v in self.worker_samples.items()},
            "worker_events": self.worker_events,
            "erred_by_prefix": dict(self.erred_by_prefix),
            "n_tasks_completed": self.n_transitions_to_memory,
            "task_groups": task_groups,
            "fine_metrics": fine,
            "inventory": self._inventory(),
        }

    def _inventory(self) -> dict:
        import platform
        sched = {"python": platform.python_version(),
                 "platform": f"{platform.system()} {platform.machine()}"}
        try:
            import psutil
            sched["scheduler_host_cpus"] = psutil.cpu_count()
            sched["scheduler_host_memory"] = psutil.virtual_memory().total
        except Exception:
            pass
        return {"scheduler": sched,
                "workers": list(self.worker_inventory.values())}

    # ------------------------------------------------------------ flush
    async def flush(self, reason: str = "manual"):
        if self._flushing:
            return
        self._flushing = True
        try:
            from .analyzer import analyze
            from .render import render_html, render_text
            from .sinks import deliver

            data = self._harvest()
            findings = analyze(data)
            html = render_html(data, findings)
            text = render_text(data, findings)
            # never block the scheduler event loop on network I/O
            url = await asyncio.get_event_loop().run_in_executor(
                None, deliver, html, text, reason
            )
            if url:
                # stdout on purpose: surfaces in the Dataproc job driver log
                print(f"\n=== Dask X-Ray report ({reason}): {url} ===\n", flush=True)
            self._flushed_once = True
        except Exception:
            log.exception("xray-reporter flush failed (reason=%s)", reason)
        finally:
            self._flushing = False


def _dask_version() -> str:
    try:
        import distributed
        return distributed.__version__
    except Exception:
        return "?"
