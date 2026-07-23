"""Scheduler preload: activate via
  DASK_DISTRIBUTED__SCHEDULER__PRELOAD='["dasklens.preload_scheduler"]'
or distributed.yaml -> distributed.scheduler.preload.
"""
from .scheduler_plugin import DaskLens


def dask_setup(scheduler):
    plugin = DaskLens(scheduler)
    scheduler.add_plugin(plugin, name=plugin.name)


async def dask_teardown(scheduler):
    plugin = scheduler.plugins.get(DaskLens.name)
    if plugin is not None:
        await plugin.flush(reason="teardown")
