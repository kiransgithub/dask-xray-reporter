"""Delivery: write the report locally, then upload to GCS using the
cluster's default service-account credentials (ADC). Returns the gs:// URL
of the HTML report, or the local path if GCS is not configured/reachable.

Env:
  DASKLENS_GCS_BUCKET   e.g. "my-team-dask-reports"   (required for upload)
  DASKLENS_GCS_PREFIX   default "dasklens"
  DASKLENS_LOCAL_DIR    default "/tmp/dasklens"
  DASKLENS_JOB_NAME     optional label (e.g. Dataproc job id) used in the
                        report filename; falls back to the cluster name

Filenames are collision-proof for downloads:
  dasklens_report_<job-or-cluster>_<utc-ts>.html
  dasklens_summary_<job-or-cluster>_<utc-ts>.txt
"""
from __future__ import annotations

import datetime as _dt
import logging
import os
import re
import socket

log = logging.getLogger("dasklens")


def _safe(label: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "-", label).strip("-") or "run"


def _labels() -> tuple[str, str]:
    """(job_label, utc timestamp) used for folder layout and filenames."""
    job = (
        os.environ.get("DASKLENS_JOB_NAME")
        or os.environ.get("DATAPROC_CLUSTER_NAME")
        or os.environ.get("DASKLENS_CLUSTER_NAME")
        or socket.gethostname()
    )
    ts = _dt.datetime.utcnow().strftime("%Y%m%d-%H%M%S")
    return _safe(job), ts


def deliver(html: str, text: str, reason: str) -> str | None:
    job, ts = _labels()
    html_name = f"dasklens_report_{job}_{ts}.html"
    txt_name = f"dasklens_summary_{job}_{ts}.txt"
    local_dir = os.environ.get("DASKLENS_LOCAL_DIR", "/tmp/dasklens")
    os.makedirs(local_dir, exist_ok=True)
    html_path = os.path.join(local_dir, html_name)
    txt_path = os.path.join(local_dir, txt_name)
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
        base = f"{prefix}/{job}/{ts}"
        bucket = storage.Client().bucket(bucket_name)
        bucket.blob(f"{base}/{html_name}").upload_from_string(
            html, content_type="text/html"
        )
        bucket.blob(f"{base}/{txt_name}").upload_from_string(
            text, content_type="text/plain"
        )
        return f"gs://{bucket_name}/{base}/{html_name}"
    except Exception:
        log.exception("GCS upload failed; report kept at %s", html_path)
        return html_path
