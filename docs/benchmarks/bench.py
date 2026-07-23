"""Benchmark harness: run one (scenario, variant) with the xray plugin.
Variant A = naive baseline; variant B = same workload after applying the
recommendation from A's report. Prints one JSON line with wall time and
the findings the report produced.
"""
import asyncio, json, os, sys, time

SCEN, VAR = sys.argv[1], sys.argv[2]
OUT = f"/home/claude/bench/{SCEN}_{VAR}"
os.environ["DASKLENS_LOCAL_DIR"] = OUT
os.environ.setdefault("DASKLENS_SAMPLE_INTERVAL_MS", "300")
os.environ.setdefault("DASKLENS_MIN_WALL_S", "5")

import dask
from distributed import Client, LocalCluster, wait

CLUSTER_KW = dict(n_workers=2, threads_per_worker=2)
if SCEN == "spill":
    CLUSTER_KW["memory_limit"] = "700MiB" if VAR == "A" else "2GiB"
if SCEN == "occupancy":
    CLUSTER_KW = dict(n_workers=2, threads_per_worker=4)


async def wl_tiny(client):
    """S1: overhead-bound. A: 100x100 chunks (3600 tasks). B: rec applied ->
    fewer, larger chunks."""
    import dask.array as da
    ch = 100 if VAR == "A" else 1500
    x = da.random.random((6000, 6000), chunks=(ch, ch))
    await client.compute(((x * 2 + 1) - x / 3).mean())


async def wl_shuffle(client):
    """S2: shuffle-bound merge. A: 48 partitions, task-based shuffle.
    B: rec applied -> repartition + p2p shuffle."""
    import numpy as np, pandas as pd
    import dask.dataframe as dd
    n = 1_200_000
    rng = np.random.default_rng(0)
    pdf = pd.DataFrame({"key": rng.integers(0, 50_000, n), "v": rng.random(n)})
    pdf2 = pd.DataFrame({"key": rng.integers(0, 50_000, n), "w": rng.random(n)})
    if VAR == "A":
        npart = 48
        dask.config.set({"dataframe.shuffle.method": "tasks"})
    else:
        npart = 8
        dask.config.set({"dataframe.shuffle.method": "p2p"})
    left = dd.from_pandas(pdf, npartitions=npart)
    right = dd.from_pandas(pdf2, npartitions=npart)
    j = left.merge(right, on="key")
    await client.compute((j["v"] + j["w"]).sum())


async def wl_spill(client):
    """S3: memory pressure. A: 960MB persisted on 2x700MiB workers -> spill.
    B: rec applied -> larger workers (2GiB)."""
    import dask.array as da
    x = da.random.random((30000, 4000), chunks=(3000, 4000))
    x = client.persist(x)
    await wait(x)
    await client.compute((x + 1).sum())
    await client.compute((x * 3).mean())


async def wl_occupancy(client):
    """S4: under-partitioned. A: 4 fat chunks on 8 threads (<=50% busy).
    B: rec applied -> npartitions >= 2-4x threads."""
    import dask.array as da
    ch = 4000 if VAR == "A" else 1000
    x = da.random.random((8000, 8000), chunks=(ch, ch))
    y = x
    for _ in range(7):
        y = da.sin(y) + da.cos(y)
    await client.compute(y.sum())


WLS = {"tiny": wl_tiny, "shuffle": wl_shuffle,
       "spill": wl_spill, "occupancy": wl_occupancy}


async def main():
    async with LocalCluster(
        asynchronous=True, dashboard_address=None,
        scheduler_kwargs={"preload": ["dasklens.preload_scheduler"]},
        **CLUSTER_KW,
    ) as cluster:
        async with Client(cluster, asynchronous=True) as client:
            t0 = time.time()
            await WLS[SCEN](client)
            wall = time.time() - t0
            await asyncio.sleep(1.0)  # let the sampler catch the tail
        await cluster.scheduler.plugins["dasklens"].flush(
            reason=f"bench-{SCEN}-{VAR}")
    with open(sorted(__import__("glob").glob(os.path.join(OUT, "dasklens_summary_*.txt")))[-1]) as fh:
        summ = fh.read()
    findings = [ln.strip() for ln in summ.splitlines()
                if ln[:2] in ("1.", "2.", "3.", "4.", "5.")]
    print(json.dumps({"scenario": SCEN, "variant": VAR,
                      "workload_wall_s": round(wall, 1),
                      "findings": findings}))


if __name__ == "__main__":
    asyncio.run(main())
