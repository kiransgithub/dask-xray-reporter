"""dask-xray-reporter: zero-touch Dask post-run performance reports.

Injected via distributed preload; collects scheduler-side telemetry and
Dask's fine performance metrics, then writes a readable HTML report with
ranked optimization recommendations to GCS when the workload finishes.
"""
from .scheduler_plugin import XRayReporter

__all__ = ["XRayReporter"]
__version__ = "0.2.0"
