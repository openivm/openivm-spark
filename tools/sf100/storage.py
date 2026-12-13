"""Publish immutable exports and expire only old SF100-owned object versions."""

import argparse
import base64
import hashlib
import http.client
import io
import json
import os
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path


ACCOUNT, CONTAINER = "ivmbench", "parquet-openivm-spark"
HOST = f"{ACCOUNT}.blob.core.windows.net"
PRODUCER = "openivm_spark_sf100"
NAME, KEY, DEST = ("BENCHMARK_STORAGE_ACCOUNT_" + x for x in ("NAME", "KEY", "CONTAINER_PARQUET_PUBLIC"))
SHA, HASH, NUM = r"[a-f0-9]{40}", r"[a-f0-9]{64}", r"[1-9][0-9]{0,19}"
PARQUET = re.compile(rf"{SHA}\.parquet")
IMAGE = re.compile(rf"({SHA})\.({NUM})\.({NUM})\.(main|pr)\.png")
PNG = b"\x89PNG\r\n\x1a\n"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def storage_settings():
    try:
        raw = base64.b64decode("".join(os.environ["BASE64_ENV"].split()), validate=True).decode("utf-8-sig")
        settings = {}
        for line in raw.splitlines():
            name, sep, value = line.strip().removeprefix("export ").partition("=")
            if name not in (NAME, KEY, DEST):
                continue
            require(sep and name not in settings, "Duplicate or malformed field")
            if value[:1] in ("'", '"') and value[-1:] == value[0]:
                value = value[1:-1]
            settings[name] = value
        require(settings[NAME] == ACCOUNT and settings[DEST] == CONTAINER, "Wrong destination")
        require(len(base64.b64decode(settings[KEY], validate=True)) == 64, "Invalid key")
        return settings
    except (KeyError, ValueError):
        raise ValueError("Invalid benchmark storage settings in BASE64_ENV") from None


def client():
    from azure.storage.blob import ContainerClient

    return ContainerClient(f"https://{HOST}", CONTAINER, credential=storage_settings()[KEY])


def strong(etag):
    return isinstance(etag, str) and re.fullmatch(r'"[!#-~]{1,128}"', etag) is not None


@contextmanager
def anonymous(method, name, headers=None):
    require(PARQUET.fullmatch(name) or IMAGE.fullmatch(name), "Noncanonical blob path")
    conn = http.client.HTTPSConnection(HOST, timeout=60)
    try:
        conn.request(method, f"/{CONTAINER}/{name}", headers={"x-ms-version": "2023-11-03", **(headers or {})})
        with conn.getresponse() as response:
            yield response
    finally:
        conn.close()


@dataclass
class Blob:
    name: str
    sha: str
    magic: bytes
    size: int | None = None
    etag: str | None = None
    meta: dict | None = None
    data: bytes | None = None


def verify(blob, *, allow_missing=False):
    with anonymous("HEAD", blob.name) as r:
        if allow_missing and r.status == 404:
            return False
        require(r.status == 200 and not r.getheader("Content-Encoding"), "Anonymous HEAD failed")
        etag = r.getheader("ETag")
        n = int(r.getheader("Content-Length", "-1"))
        require(strong(etag) and (blob.etag is None or etag == blob.etag), "Public ETag mismatch")
        require(len(blob.magic) <= n <= 8 << 30 and (blob.size is None or n == blob.size), "Public size mismatch")
        require(all(r.getheader("x-ms-meta-" + k) == v for k, v in (blob.meta or {}).items()), "Blob metadata mismatch")
        mime = "image/png" if blob.magic == PNG else "application/vnd.apache.parquet"
        require(r.getheader("Content-Type") == mime, "Unexpected public content type")
    end = len(blob.magic) - 1
    with anonymous("GET", blob.name, {"If-Match": etag, "Range": f"bytes=0-{end}"}) as r:
        require(r.status == 206 and r.getheader("ETag") == etag and r.getheader("Content-Range") == f"bytes 0-{end}/{n}"
                and r.read(end + 2) == blob.magic, "Anonymous conditional range failed")
    with anonymous("GET", blob.name, {"If-Match": etag}) as r:
        require(r.status == 200 and r.getheader("ETag") == etag and int(r.getheader("Content-Length", "-1")) == n,
                "Anonymous conditional read failed")
        h, read = hashlib.sha256(), 0
        while chunk := r.read(1 << 20):
            read += len(chunk)
            require(read <= n, "Oversize public response")
            h.update(chunk)
        require(read == n and h.hexdigest() == blob.sha, "Public SHA-256 mismatch")
    return True


def bounded(path, limit):
    require(not path.is_symlink() and path.is_file() and path.stat().st_size <= limit, "Missing or invalid artifact")
    return path.read_bytes()


def dimensions(data):
    from PIL import Image

    with Image.open(io.BytesIO(data), formats=["PNG"]) as image:
        w, h = image.size
        require(w <= 16384 and h <= 16384 and w * h <= 32_000_000 and not image.is_animated, "Invalid PNG dimensions")
        image.verify()
    with Image.open(io.BytesIO(data), formats=["PNG"]) as image:
        image.load()
    require(data.endswith(b"\0\0\0\0IEND\xaeB`\x82"), "Truncated or trailing PNG data")
    return w, h


def bundle(directory, report, head, run, attempt, etag):
    require(re.fullmatch(SHA, head) and re.fullmatch(NUM, run) and re.fullmatch(NUM, attempt), "Invalid execution")
    comparison = f"{run}.{attempt}"
    require(report["comparison_id"] == comparison and report["pr"]["sha"] == head
            and re.fullmatch(SHA, report["site_sha"]) and re.fullmatch(HASH, report["parquet_sha256"]),
            "Wrong report identity")
    require(not directory.is_symlink() and {p.name for p in directory.iterdir()} ==
            {f"{r}.{s}" for r in ("main", "pr") for s in ("json", "png")}, "Expected two flat PNG/receipt pairs")
    require(strong(etag), "Invalid publisher ETag")
    assets = []
    for role in ("main", "pr"):
        data = bounded(directory / f"{role}.png", 32 << 20)
        receipt = json.loads(bounded(directory / f"{role}.json", 64 << 10))
        w, h = dimensions(data)
        digest = hashlib.sha256(data).hexdigest()
        require(re.fullmatch(SHA, report[role]["sha"]) and
                report[role]["execution_id"] == f"{comparison}.{role}", "Invalid report/ETag")
        expected = dict(role=role, execution_id=report[role]["execution_id"], sha=report[role]["sha"],
                        comparison_id=comparison, parquet_etag=etag, parquet_sha256=report["parquet_sha256"],
                        png_sha256=digest, width=w, height=h, renderer_commit_sha=report["site_sha"])
        require(type(receipt["width"]) is int and type(receipt["height"]) is int
                and receipt == expected, "Renderer receipt mismatch")
        receipt_hash = hashlib.sha256(json.dumps(expected, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        meta = dict(producer=PRODUCER, run_id=run, run_attempt=attempt, role=role, sha256=digest,
                    receipt_sha256=receipt_hash)
        assets.append(Blob(f"{head}.{run}.{attempt}.{role}.png", digest, PNG, len(data), meta=meta, data=data))
    return Blob(head + ".parquet", report["parquet_sha256"], b"PAR1", etag=etag,
                meta=dict(producer=PRODUCER, run_id=run, run_attempt=attempt)), assets


def publish_missing(assets):
    from azure.core.exceptions import ResourceExistsError, ResourceModifiedError
    from azure.storage.blob import ContentSettings

    with client() as container:
        for b in assets:
            try:
                container.upload_blob(b.name, b.data, overwrite=False, metadata=b.meta,
                                      content_settings=ContentSettings(content_type="image/png", cache_control="public, immutable"))
            except (ResourceExistsError, ResourceModifiedError) as exc:
                if exc.status_code not in (409, 412):
                    raise
            verify(b)  # On a conflict, accept only identical bytes *and* receipt metadata.


def process_images(parquet, assets, publish):
    verify(parquet)
    missing = [b for b in assets if not verify(b, allow_missing=publish)]
    if missing:
        publish_missing(missing)
    with anonymous("HEAD", parquet.name, {"If-Match": parquet.etag}) as response:
        require(response.status == 200 and response.getheader("ETag") == parquet.etag, "Snapshot superseded")


def owned(name, meta):
    if not meta or meta.get("producer") != PRODUCER or not all(re.fullmatch(NUM, meta.get(k, "")) for k in ("run_id", "run_attempt")):
        return False
    if m := IMAGE.fullmatch(name):
        return m.groups()[1:] == (meta["run_id"], meta["run_attempt"], meta.get("role"))
    return bool(PARQUET.fullmatch(name))


def cleanup(container, now):
    from azure.core import MatchConditions
    from azure.core.exceptions import ResourceModifiedError, ResourceNotFoundError

    cutoff = now - timedelta(days=30)
    for blob in container.list_blobs(include=["metadata"]):
        if not owned(blob.name, blob.metadata) or blob.last_modified >= cutoff:
            continue
        etag = blob.etag
        if re.fullmatch(r"0x[0-9A-Fa-f]+", etag or ""):
            etag = f'"{etag}"'
        require(strong(etag), "Missing strong list ETag for owned blob")
        try:
            container.delete_blob(blob.name, etag=etag, match_condition=MatchConditions.IfNotModified)
        except (ResourceNotFoundError, ResourceModifiedError) as exc:
            if exc.status_code not in (404, 412):
                raise


def main():
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(dest="command", required=True)
    v = commands.add_parser("verify-parquet")
    v.add_argument("--path", type=Path, required=True)
    v.add_argument("--head", required=True)
    v.add_argument("--etag", required=True)
    for action in ("publish-images", "verify-images"):
        v = commands.add_parser(action)
        for key in ("dir", "report", "head", "run", "attempt", "etag"):
            v.add_argument("--" + key, required=True)
    commands.add_parser("cleanup")
    args = p.parse_args()
    if args.command == "cleanup":
        with client() as container:
            cleanup(container, datetime.now(timezone.utc))
    elif args.command == "verify-parquet":
        require(re.fullmatch(SHA, args.head), "Invalid head SHA")
        with args.path.open("rb") as f:
            digest = hashlib.file_digest(f, "sha256").hexdigest()
        require(strong(args.etag), "Invalid publisher ETag")
        verify(Blob(args.head + ".parquet", digest, b"PAR1", args.path.stat().st_size, etag=args.etag))
    else:
        report = json.loads(bounded(Path(args.report), 16 << 20))
        process_images(*bundle(Path(args.dir), report, args.head, args.run, args.attempt, args.etag), args.command == "publish-images")


if __name__ == "__main__":
    # Azure authentication errors can include the signed string: expose the status, not its body.
    import sys

    if sys.argv[1:2] in (["cleanup"], ["publish-images"]):
        from azure.core.exceptions import AzureError

        try:
            main()
        except AzureError as exc:
            sys.exit(f"Azure storage operation failed: {type(exc).__name__} (HTTP {getattr(exc, 'status_code', None)})")
    else:
        main()
