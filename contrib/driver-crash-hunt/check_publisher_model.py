import asyncio
import json
import os
from pathlib import Path
import sys

root = Path(os.environ["SPECULAR_ROOT"])
work = Path(__file__).resolve().parent
os.environ["SPECULAR_WORK_DIR"] = str(work)
sys.path.insert(0, str(root / "src"))
from specular.tlc_tasks import start_tlc, wait_tlc


async def main():
    for name, repair in [("current", "FALSE"), ("repair-model", "TRUE")]:
        config = work / f"PublisherRetry-{name}.cfg"
        config.write_text(f"CONSTANT RepairBeforePublish = {repair}\nSPECIFICATION Spec\n"
                          "INVARIANT RetryDoesNotRefuse\nINVARIANT RepairIsExact\nCHECK_DEADLOCK FALSE\n")
        task = await start_tlc(str(work), "PublisherRetry.tla", config.name,
                               ["-w", "2", "-m", "1G", "-M", "1G", "-t", "2"])
        result = await wait_tlc([task["task_id"]], 120)
        (work / f"publisher-model-{name}.json").write_text(json.dumps(result, indent=2))
        print(json.dumps(result), flush=True)


asyncio.run(main())
