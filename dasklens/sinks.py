"""Delivery: write the report locally, then upload to GCS using the
cluster's default service-account credentials (ADC). Returns the gs:// URL
of the HTML report, or the local path if GCS is not configured/reachable.

Env:
  DASKLENS_GCS_BUCKET   e.g. "my-team-dask-reports"   (required for upload)
  DASKLENS_GCS_PREFIX   default "dasklens"
  DASKLENS_LOCAL_DIR    default "/tmp/dasklens"
"""
from __future__ import annotations

import datetime as _dt
import logging
import os
import socket

log = logging.getLogger("dasklens")


def _run_id() -> str:
    cluster = (
        os.environ.get("DATAPROC_CLUSTER_NAME")
        or os.environ.get("DASKLENS_CLUSTER_NAME")
        or socket.gethostname()
    )
    ts = _dt.datetime.utcnow().strftime("%Y%m%d-%H%M%S")
    return f"{cluster}/{ts}"


def deliver(html: str, text: str, reason: str) -> str | None:
    local_dir = os.environ.get("DASKLENS_LOCAL_DIR", "/tmp/dasklens")
    os.makedirs(local_dir, exist_ok=True)
    html_path = os.path.join(local_dir, "report.html")
    txt_path = os.path.join(local_dir, "summary.txt")
    with open(html_path, "w") as fh:
        fh.write(html)
    with open(txt_path, "w") as fh:
        fh.write(text)

    bucket_name = os.environ.get("DASKLENS_GCS_BUCKET")
    if not bucket_name:
        log.warning("DASKLENS_GCS_BUCKET not set; report kept at %s", html_path)
        return html_path
    try:
        from google.cloud import storage

        prefix = os.environ.get("DASKLENS_GCS_PREFIX", "dasklens")
        base = f"{prefix}/{_run_id()}"
        bucket = storage.Client().bucket(bucket_name)
        bucket.blob(f"{base}/report.html").upload_from_string(
            html, content_type="text/html"
        )
        bucket.blob(f"{base}/summary.txt").upload_from_string(
            text, content_type="text/plain"
        )
        return f"gs://{bucket_name}/{base}/report.html"
    except Exception:
        log.exception("GCS upload failed; report kept at %s", html_path)
        return html_path
