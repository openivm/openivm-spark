"""Run the pinned site's genuine Export to PNG for both measured executions."""

import argparse
import json
import os
import re
import signal
import subprocess
import time
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen


ORIGIN = "http://127.0.0.1:4175"
CONTAINER = "https://ivmbench.blob.core.windows.net/parquet-openivm-spark"


def render(site, report, out):
    head = report["pr"]["sha"]
    digest = report["parquet_sha256"]
    if not re.fullmatch("[0-9a-f]{40}", head) or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Invalid comparison artifact identity")
    data = urlencode({"data": f"{CONTAINER}/{head}.parquet"})
    out.mkdir(parents=True, exist_ok=False)
    server = subprocess.Popen(["npm", "run", "preview", "--", "--host", "127.0.0.1", "--port", "4175",
                               "--strictPort"], cwd=site, start_new_session=True)
    try:
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            if server.poll() is not None:
                raise RuntimeError(f"Pinned preview exited early with code {server.returncode}")
            try:
                with urlopen(f"{ORIGIN}/benchmark/", timeout=2) as response:
                    if response.status == 200:
                        break
            except URLError:
                time.sleep(0.25)
        else:
            raise RuntimeError("Pinned preview did not start")
        for role in ("main", "pr"):
            record = report[role]
            url = f"{ORIGIN}/benchmark/?{data}#openivm/overview?sf=100&role={role}"
            subprocess.run(["node", "tools/render-benchmark.mjs", "--url", url, "--expected-role", role,
                            "--expected-execution-id", record["execution_id"], "--expected-sha", record["sha"],
                            "--expected-parquet-sha256", digest, "--output", str(out / f"{role}.png"),
                            "--receipt", str(out / f"{role}.json")], check=True, cwd=site, timeout=600)
    finally:
        if server.poll() is None:
            os.killpg(server.pid, signal.SIGTERM)
            server.wait(timeout=15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    render(args.site.resolve(strict=True), json.loads(args.report.read_text()), args.out.resolve())
