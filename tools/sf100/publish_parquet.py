"""Call the pinned, conditional ivm-bench publisher with only the required secret fields."""

import json
import os
import re
import subprocess
from pathlib import Path

from storage import storage_settings, strong


def publish():
    head = os.environ["HEAD_SHA"]
    run, attempt = os.environ["GITHUB_RUN_ID"], os.environ["MEASURED_ATTEMPT"]
    if not re.fullmatch("[0-9a-f]{40}", head) or not all(re.fullmatch("[1-9][0-9]*", n) for n in (run, attempt)):
        raise ValueError("Invalid measurement identity")
    blob = f"{head}.parquet"
    env = {"PATH": os.environ["PATH"], "PAIRED_RUN_ID": run, "PAIRED_RUN_ATTEMPT": attempt, **storage_settings()}
    result = subprocess.run(["node", "bench/tools/dashboard-publish.mjs", "paired",
                             str(Path("measured/paired.parquet").resolve(strict=True)), blob],
                            capture_output=True, env=env, timeout=300)
    if result.returncode:
        reason = {3: "newer measurement already published", 4: "existing blob not owned by this producer"}
        raise RuntimeError(f"Paired publisher failed ({result.returncode}): "
                           f"{reason.get(result.returncode, 'upload refused or failed')}")
    receipt = json.loads(result.stdout)
    url = f"https://ivmbench.blob.core.windows.net/parquet-openivm-spark/{blob}"
    if receipt.get("status") != "uploaded" or receipt.get("blob") != blob or receipt.get("url") != url:
        raise RuntimeError("Publisher did not confirm the requested canonical snapshot")
    etag = receipt.get("etag")
    if not strong(etag):
        raise RuntimeError("Publisher did not return a strong ETag for its conditional write")
    for key, name in (("GITHUB_OUTPUT", "etag"), ("GITHUB_ENV", "SNAPSHOT_ETAG")):
        with open(os.environ[key], "a", encoding="utf-8") as f:
            print(f"{name}={etag}", file=f)
    print(url)


if __name__ == "__main__":
    publish()
