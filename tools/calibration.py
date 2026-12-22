"""Reproduce the public, aggregate-only exp001 dashboard archive from local history."""

import json
from pathlib import Path

from spillway.metrics import capture, summarize

APPS = {
    "r003": "app-20261221104409-0001",
    "r004": "app-20261221104445-0002",
    "r001": "app-20261221104336-0000",
}

if __name__ == "__main__":
    rows = {}
    for key, app in APPS.items():
        rows[key] = {"application_id": app, "summary": summarize(capture(app))}
    Path("web/calibration.json").write_text(json.dumps(rows, indent=2) + "\n")
