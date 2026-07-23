"""Scheduler preload: activate via
  DASK_DISTRIBUTED__SCHEDULER__PRELOAD='["dask_xray_reporter.preload_scheduler"]'
or distributed.yaml -> distributed.scheduler.preload.
"""
from .scheduler_plugin import XRayReporter


def dask_setup(scheduler):
    plugin = XRayReporter(scheduler)
    scheduler.add_plugin(plugin, name=plugin.name)


async def dask_teardown(scheduler):
    plugin = scheduler.plugins.get(XRayReporter.name)
    if plugin is not None:
        await plugin.flush(reason="teardown")
