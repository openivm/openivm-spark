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
    for name, proof in [("old", "FALSE"), ("fixed", "TRUE")]:
        config = work / f"CrashPublish-{name}.cfg"
        config.write_text((work / "CrashPublish.cfg").read_text().replace("FALSE\nSPECIFICATION", f"{proof}\nSPECIFICATION"))
        task = await start_tlc(str(work), "CrashPublish.tla", config.name, ["-w", "2", "-m", "1G", "-M", "1G", "-t", "2"])
        result = await wait_tlc([task["task_id"]], 120)
        (work / f"model-{name}.json").write_text(json.dumps(result, indent=2))
        print(json.dumps(result), flush=True)


asyncio.run(main())
