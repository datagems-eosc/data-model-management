"""The OpenAPI export runs where the docs are built: CI, with only `dev.env`."""

import json
import os
import subprocess
import sys
from pathlib import Path

from dmm_api.main import app

ROOT = Path(__file__).resolve().parents[1]


def test_the_export_writes_the_apps_document_without_a_grafeo_token(tmp_path):
    out = tmp_path / "openapi.json"
    # Only what any shell has: none of the service's settings, which the
    # script reads from dev.env, and no Grafeo token, which dev.env lacks.
    env = {"PATH": os.environ["PATH"], "HOME": str(tmp_path)}
    result = subprocess.run(
        [sys.executable, "scripts/export_openapi.py", str(out)],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr[-500:]
    assert json.loads(out.read_text()) == app.openapi()
