# dask-xray-reporter

Zero-touch, human-readable performance reports for Dask on GCP Dataproc.
No dashboard, no user code changes: a `SchedulerPlugin` injected via
distributed *preload* records telemetry during the run and, when the
workload finishes, writes a self-contained HTML report (with ranked
optimization recommendations) to GCS. The `gs://` link is also printed to
stdout so it shows up at the end of the Dataproc job driver output.

## How it works

- **Collection (scheduler-side, cheap):** a 5s `PeriodicCallback` samples
  the worker heartbeat metrics Dask already collects (`WorkerState.metrics`:
  CPU, RSS, spill bytes, event-loop lag, and GPU utilization/memory when
  `pynvml` is installed). Lifecycle hooks track worker churn, client
  sessions, and failed tasks.
- **Harvest at flush:** `Scheduler.task_groups` (per-prefix durations,
  bytes, state counts) and `Scheduler.cumulative_worker_metrics` — Dask's
  *fine performance metrics*, which break wall time into `thread-cpu`,
  `thread-noncpu`, `disk-read/write`, `serialize`, `compress`, transfer, etc.
- **Analysis:** a rules engine converts those counters into plain-English
  findings ranked by severity (spill, shuffle-bound, tiny tasks, idle
  cluster, GIL contention, serialization overhead, idle GPUs, failures).
- **Flush triggers:** graceful scheduler close / preload `dask_teardown`
  (ephemeral clusters), plus a fallback when the **last client disconnects**
  (grace window `XRAY_FLUSH_GRACE_S`, default 20s) in case teardown is a
  hard kill.
- **Delivery:** self-contained HTML + text summary to
  `gs://$XRAY_GCS_BUCKET/$XRAY_GCS_PREFIX/<cluster>/<utc-ts>/` using the
  cluster service account (ADC). Local copy always kept in `/tmp/dask-xray`.

## Injecting into your Docker image

```dockerfile
RUN pip install --no-cache-dir \
      dask-xray-reporter[gcs,gpu]        # or: pip install /opt/wheels/...

ENV DASK_DISTRIBUTED__SCHEDULER__PRELOAD='["dask_xray_reporter.preload_scheduler"]' \
    DASK_DISTRIBUTED__ADMIN__SYSTEM_MONITOR__GIL__ENABLED=true \
    XRAY_GCS_BUCKET=my-team-dask-reports \
    XRAY_GCS_PREFIX=dask-xray
```

That's it — every `dask scheduler` launched from this image is
instrumented. Workers need no preload; their standard heartbeats already
carry the metrics (install `pynvml` in the image for GPU visibility).

Alternative to env vars: drop a `distributed.yaml` into `/etc/dask/`:

```yaml
distributed:
  scheduler:
    preload: ["dask_xray_reporter.preload_scheduler"]
  admin:
    system-monitor:
      gil:
        enabled: true
```

## Dataproc notes

- Grant the cluster service account `roles/storage.objectCreator` on the
  report bucket.
- `DATAPROC_CLUSTER_NAME` (or `XRAY_CLUSTER_NAME`) is used in the report
  path; set it in the image or init action if not already present.
- For a Dataproc job, the final driver log line is
  `=== Dask X-Ray report (...): gs://... ===` — users click straight
  through without ever touching the dashboard.

## Configuration

| Env var | Default | Meaning |
| --- | --- | --- |
| `XRAY_GCS_BUCKET` | (unset) | Report bucket; local-only if unset |
| `XRAY_GCS_PREFIX` | `dask-xray` | Object prefix |
| `XRAY_SAMPLE_INTERVAL_MS` | `5000` | Telemetry sample interval |
| `XRAY_FLUSH_GRACE_S` | `20` | Wait after last client disconnect |
| `XRAY_LOCAL_DIR` | `/tmp/dask-xray` | Local report copy |

## Version compatibility

Supported from `distributed >= 2022.2`. Fine performance metrics require
`>= 2023.6`; on older versions the analyzer automatically falls back to
`TaskGroup.all_durations` (compute/transfer/deserialize) — you lose the
GIL/serialize granularity but sampling, findings, and the report all work.
Spill metrics handle both the `spilled_bytes` and older `spilled_nbytes`
heartbeat key names. If a hook such as `before_close` is missing in a very
old release, the preload `dask_teardown` and last-client-disconnect
triggers still flush the report.
