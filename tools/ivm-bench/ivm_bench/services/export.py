"""Export the native main-to-PR diff through the pinned site's own Export button."""

import hashlib
import io
import secrets
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.request import Request, urlopen

from ivm_bench.adapters import process
from ivm_bench.adapters.docker import Docker
from ivm_bench.adapters.storage import canonical_etag, strong
from ivm_bench.cli import log
from ivm_bench.domain.comparison import Comparison, is_digest
from ivm_bench.domain.documents import canonical_json, decode_json, read_bounded
from ivm_bench.domain.errors import IvmBenchError, require
from ivm_bench.services.engine import PREVIEW
from ivm_bench.services.markdown import diff_url

EXPORTS = {"diff.png", "diff.json"}
# The public container's CORS rules admit browser reads only from this preview origin and the live site.
PREVIEW_ORIGIN = "http://127.0.0.1:4175"


def _tokens(header: str | None) -> set[str]:
    return {token.strip().lower() for token in (header or "").split(",")}


def require_cors(url: str, origin: str, etag: str) -> None:
    """Fail before the browser does when a page on `origin` could not read this snapshot the way the site does.

    Chromium, Firefox and WebKit send the site's HEAD without a preflight and preflight its ranged GET for
    `if-match` alone, because a single byte range is a CORS-safelisted request header. The page must be able to
    read this snapshot's own ETag from the HEAD, and a 206 whose Content-Range matches the HEAD's length.
    """
    def readable(response: Any, header: str) -> bool:
        return (response.headers.get("Access-Control-Allow-Origin") in (origin, "*")
                and bool({header, "*"} & _tokens(response.headers.get("Access-Control-Expose-Headers"))))

    def head() -> int | None:
        with urlopen(Request(url, method="HEAD", headers={"Origin": origin}), timeout=30) as response:
            size = response.headers.get("Content-Length") or ""
            if (response.status == 200 and readable(response, "etag") and size.isascii() and size.isdigit()
                    and canonical_etag(response.headers.get("ETag")) == etag):
                return int(size)
        return None

    def preflight() -> bool:
        request = Request(url, method="OPTIONS", headers={"Origin": origin, "Access-Control-Request-Method": "GET",
                                                           "Access-Control-Request-Headers": "if-match"})
        with urlopen(request, timeout=30) as response:
            return (response.headers.get("Access-Control-Allow-Origin") in (origin, "*")
                    and bool({"if-match", "*"} & _tokens(response.headers.get("Access-Control-Allow-Headers"))))

    def ranged(size: int) -> bool:
        request = Request(url, headers={"Origin": origin, "Range": "bytes=0-3", "If-Match": etag})
        with urlopen(request, timeout=30) as response:
            return (response.status == 206 and readable(response, "content-range")
                    and response.headers.get("Content-Range") == f"bytes 0-3/{size}"
                    and response.read(5) == b"PAR1")

    try:
        size = head()
        admitted = size is not None and preflight() and ranged(size)
    except (URLError, ConnectionError):
        admitted = False
    require(admitted, f"A page on {origin} could not read the snapshot's ETag {etag} with HEAD "
                      "or its pinned byte ranges with GET (CORS)")


def png_dimensions(data: bytes) -> tuple[int, int]:
    from PIL import Image

    with Image.open(io.BytesIO(data), formats=["PNG"]) as image:
        width, height = image.size
        require(width <= 16384 and height <= 16384 and width * height <= 32_000_000 and not image.is_animated,
                "Invalid PNG dimensions")
        image.verify()
    with Image.open(io.BytesIO(data), formats=["PNG"]) as image:
        image.load()
    require(data.endswith(b"\0\0\0\0IEND\xaeB`\x82"), "Truncated or trailing PNG data")
    return width, height


@dataclass(frozen=True, repr=False)
class PngExport:
    """A native diff PNG whose receipt names both executions and the exact snapshot version."""

    role: str
    data: bytes
    sha256: str
    receipt_sha256: str

    @classmethod
    def load(cls, exports: Path, comparison: Comparison, parquet_sha256: str, etag: str,
             history_sha256: str | None = None) -> "PngExport":
        data = read_bounded(exports / "diff.png", 32 << 20)
        receipt = decode_json(read_bounded(exports / "diff.json", 64 << 10).decode("utf-8"))
        width, height = png_dimensions(data)
        digest = hashlib.sha256(data).hexdigest()
        expected = dict(view="diff", layout="compact",
                        main_execution_id=comparison.execution_id("main"), main_sha=comparison.main_sha,
                        pr_execution_id=comparison.execution_id("pr"), pr_sha=comparison.head_sha,
                        comparison_id=comparison.id, parquet_etag=etag, parquet_sha256=parquet_sha256,
                        png_sha256=digest, width=width, height=height, renderer_commit_sha=comparison.renderer.commit)
        if history_sha256 is not None:
            require(is_digest(history_sha256), "Invalid expected history digest")
            expected["history_sha256"] = history_sha256
        require(isinstance(receipt, dict), "The diff renderer receipt is not a JSON object")
        fields = sorted(receipt.keys() ^ expected.keys())
        require(not fields, f"The diff renderer receipt has missing or unexpected fields: {', '.join(fields)}")
        observed = {**receipt, "parquet_etag": canonical_etag(receipt["parquet_etag"])}
        mismatched = sorted(key for key in expected
                            if observed[key] != expected[key] or type(observed[key]) is not type(expected[key]))
        require(not mismatched, f"The diff renderer receipt disagrees on {', '.join(mismatched)}")
        return cls("diff", data, digest, hashlib.sha256(canonical_json(expected).encode()).hexdigest())


def verified_exports(exports: Path, comparison: Comparison, parquet_sha256: str, etag: str,
                     history_sha256: str | None = None) -> list[PngExport]:
    require(strong(etag), "Invalid snapshot ETag")
    require(not exports.is_symlink() and exports.is_dir() and {p.name for p in exports.iterdir()} == EXPORTS,
            "Expected exactly one flat diff PNG/receipt pair")
    return [PngExport.load(exports, comparison, parquet_sha256, etag, history_sha256)]


class SiteExporter:
    def __init__(self, docker: Docker, image: str, site: Path) -> None:
        self.docker = docker
        self.image = image
        self.site = site

    def build(self) -> None:
        """Install the site's locked dependencies and build it; astro stamps the checkout's commit."""
        for argv in (["npm", "ci", "--no-audit", "--no-fund"], ["npm", "run", "build"]):
            process.run(argv, cwd=self.site, timeout=1200)

    def export(self, comparison: Comparison, report: dict[str, Any], data_url: str, etag: str,
               out: Path, history_sha256: str | None = None) -> list[PngExport]:
        """Export the diff, then prove its receipt names both executions and the served snapshot version.

        Exports land in a staging sibling that replaces `out` only once verified, so a failed render can be retried.
        The caller holds the engine lease, so nothing else uses this checkout, its staging or the preview port.
        """
        require(not out.exists() or not any(out.iterdir()), f"{out} already holds exports")
        origin = PREVIEW_ORIGIN
        require_cors(data_url, origin, etag)
        staging = out.with_name(f"{out.name}.partial")
        if staging.exists():
            shutil.rmtree(staging)
        staging.mkdir(parents=True)
        self.build()
        # Under the engine lease, an Astro preview lock can only be left by a killed render.
        host = self.docker.container["id"]
        (self.site / ".astro" / "preview.json").unlink(missing_ok=True)
        port = origin.rsplit(":", 1)[1]
        name = f"ivm-bench-render-{comparison.id.replace('.', '-')}-{secrets.token_hex(4)}"
        user = f"{self.site.stat().st_uid}:{self.site.stat().st_gid}"
        # Sharing this container's network lets the browser reach the preview and a local Parquet server.
        self.docker.run("run", "--detach", "--name", name, "--network", f"container:{host}",
                        "--label", PREVIEW, "--shm-size", "2g", "--user", user, "--env", "HOME=/tmp",
                        "--volume", f"{self.docker.host_path(self.site)}:/work/site",
                        "--volume", f"{self.docker.host_path(staging)}:/work/out", "--workdir", "/work/site",
                        self.image, "npm", "run", "preview", "--", "--host", "127.0.0.1", "--port", port,
                        "--strictPort")
        try:
            self._await(origin, name)
            log("exporting the native main-to-PR diff")
            url = diff_url(origin, data_url, comparison, history_sha256)
            self.docker.run("exec", "--workdir", "/work/site", name, "node", "tools/render-benchmark.mjs",
                            "--view", "diff", "--layout", "compact", "--url", url,
                            "--expected-main-execution-id", comparison.execution_id("main"),
                            "--expected-main-sha", comparison.main_sha,
                            "--expected-pr-execution-id", comparison.execution_id("pr"),
                            "--expected-pr-sha", comparison.head_sha,
                            "--expected-parquet-sha256", report["parquet_sha256"],
                            *(["--expected-history-sha256", history_sha256] if history_sha256 else []),
                            "--output", "/work/out/diff.png", "--receipt", "/work/out/diff.json",
                            capture=False, timeout=600)
        finally:
            self.docker.discard("container", name)
        exports = verified_exports(staging, comparison, report["parquet_sha256"], etag, history_sha256)
        if out.exists():
            out.rmdir()
        staging.rename(out)
        return exports

    def _await(self, origin: str, name: str) -> None:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if self.docker.run("inspect", "--format", "{{.State.Running}}", name) != "true":
                self.docker.run("logs", "--tail", "40", name, capture=False, check=False)
                raise IvmBenchError(f"The pinned site preview exited before serving {origin}")
            try:
                with urlopen(f"{origin}/benchmark/", timeout=2) as response:
                    if response.status == 200:
                        return
            except (URLError, ConnectionError):
                pass
            time.sleep(0.5)
        raise IvmBenchError("The pinned site preview did not start within 90 s")
