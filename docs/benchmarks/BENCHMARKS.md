# Benchmarks: do the recommendations actually help?

Method: four realistic Dask anti-patterns, each run twice on a LocalCluster
(distributed 2026.7.1, 2 workers) with the DaskLens plugin active. Variant A is
the naive baseline; variant B applies **only what A's report recommended**,
then reruns the identical workload. Harness: `docs/benchmarks/bench.py`;
per-run reports are in this directory.

| Scenario | Baseline problem | A report said | Change applied | A wall | B wall | Speedup |
| --- | --- | --- | --- | ---: | ---: | ---: |
| tiny | 3,600 100x100 chunks, elementwise math | HIGH transfer rivals compute; MEDIUM tasks tiny, repartition larger | chunks 100 -> 1500 | 21.8-23.0s | 1.7-2.4s | **~9.6x** |
| shuffle | 1.2M-row merge, 48 partitions, task shuffle | HIGH transfer-bound: repartition, enable p2p | 48 -> 8 partitions + p2p shuffle | 18.8s | 10.9s | **1.7x** |
| spill | 960 MB persisted on 2x700 MiB workers | HIGH spilled 0.4-0.5 GiB: larger workers or smaller partitions | memory_limit 700 MiB -> 2 GiB | 5.2-10.7s | 3.0-3.1s | **~3.5x** |
| occupancy | 4 fat chunks on 8 threads (57% idle) | MEDIUM cluster idle: npartitions >= 2-4x threads | chunks 4000 -> 1000 (4 -> 64 tasks) | 17.3s | 13.1-14.7s | **1.3x** |

All four baselines were correctly diagnosed, and applying the report's own
recommendation produced a measurable speedup in every case. Optimized (B)
runs came back with no high/medium findings.

## Robustness fixes that came out of benchmarking

1. **"Threads wait more than they compute" over-triggered.** Trivial
   arithmetic on large arrays is memory-bandwidth-bound, so `thread-noncpu`
   legitimately dominates even in healthy runs -- no threshold separates that
   from GIL contention. Fix: the GIL rule now uses the direct
   `gil_contention` heartbeat metric as the authoritative signal (medium
   severity when contention > 25%); without that metric, noncpu dominance is
   reported only as an info-level note suggesting enabling the GIL monitor.
2. **Idle-cluster rule wall-time gate made configurable**
   (`DASKLENS_MIN_WALL_S`, default 120s) so short jobs don't get spurious idle
   findings while benchmarks/tests can lower it.
3. **Spill scenario tuning note:** aggressive reductions (e.g. `.std()`) on
   memory-tight workers can OOM-kill workers outright rather than spill;
   the report's spill finding covers the survivable case, while repeated
   KilledWorker errors surface through the failed-task finding.

## Caveats

- Single-machine LocalCluster: "network" transfer is loopback, so absolute
  transfer costs on a real Dataproc cluster will be larger, which makes the
  shuffle findings more (not less) valuable there.
- CPU-only environment: the GPU-idle rule is untested here; validate on a
  RAPIDS cluster.
- Speedups are workload-dependent; the claim being validated is that the
  *diagnosis is correct* and the *recommended change helps*, not a specific
  multiplier.
