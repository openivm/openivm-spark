"""The public benchmark container: key-authenticated writes, anonymous reads, and redacted errors."""

import base64
import hashlib
import http.client
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

from ivm_bench.domain.errors import IvmBenchError, require

ACCOUNT, CONTAINER = "ivmbench", "parquet-openivm-spark"
HOST = f"{ACCOUNT}.blob.core.windows.net"
BASE_URL = f"https://{HOST}/{CONTAINER}"
# The public site the report links to; the container's CORS rules must admit its reads.
SITE_ORIGIN = "https://openivm.org"
# Every published blob carries this producer marker; retention deletes nothing else.
PRODUCER = "openivm_spark_sf100"
NAME, KEY, DEST = ("BENCHMARK_STORAGE_ACCOUNT_" + x for x in ("NAME", "KEY", "CONTAINER_PARQUET_PUBLIC"))
SHA, NUM = r"[a-f0-9]{40}", r"[1-9][0-9]{0,19}"
PARQUET = re.compile(rf"{SHA}\.parquet")
IMAGE = re.compile(rf"({SHA})\.({NUM})\.({NUM})\.(main|pr|diff)\.png")
PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
PARQUET_MAGIC = b"PAR1"


@dataclass(frozen=True, repr=False)
class StorageSettings:
    """The three benchmark storage fields of the base64 dotenv secret; the key is never printed."""

    account: str
    container: str
    key: str

    def __repr__(self) -> str:
        return f"StorageSettings({self.account}/{self.container})"

    def environment(self) -> dict[str, str]:
        return {NAME: self.account, KEY: self.key, DEST: self.container}

    @classmethod
    def from_environment(cls) -> "StorageSettings":
        try:
            raw = base64.b64decode("".join(os.environ["BASE64_ENV"].split()), validate=True).decode("utf-8-sig")
            fields: dict[str, str] = {}
            for line in raw.splitlines():
                name, sep, value = line.strip().removeprefix("export ").partition("=")
                if name not in (NAME, KEY, DEST):
                    continue
                require(sep and name not in fields, "Duplicate or malformed field")
                if value[:1] in ("'", '"') and value[-1:] == value[0]:
                    value = value[1:-1]
                fields[name] = value
            require(fields[NAME] == ACCOUNT and fields[DEST] == CONTAINER, "Wrong destination")
            require(len(base64.b64decode(fields[KEY], validate=True)) == 64, "Invalid key")
            return cls(fields[NAME], fields[DEST], fields[KEY])
        except (KeyError, ValueError, IvmBenchError):
            raise IvmBenchError("Invalid benchmark storage settings in BASE64_ENV") from None


def strong(etag: object) -> bool:
    return isinstance(etag, str) and re.fullmatch(r'"[!#-~]{1,128}"', etag) is not None


def canonical_etag(etag: object) -> object:
    """Azure answers clients that send no x-ms-version (browsers, list results) with the same ETag unquoted."""
    if isinstance(etag, str) and re.fullmatch(r"0x[0-9A-Fa-f]{1,64}", etag):
        return f'"{etag}"'
    return etag


def public_url(name: str) -> str:
    return f"{BASE_URL}/{name}"


@contextmanager
def container_client(settings: StorageSettings) -> Iterator[Any]:
    """A key-authenticated container client whose Azure errors expose only their type and status."""
    from azure.core.exceptions import AzureError
    from azure.storage.blob import ContainerClient

    try:
        with ContainerClient(f"https://{HOST}", CONTAINER, credential=settings.key) as client:
            yield client
    except AzureError as error:
        # Authentication errors can include the signed string: never surface the message.
        status = getattr(error, "status_code", None)
        raise IvmBenchError(f"Azure storage operation failed: {type(error).__name__} (HTTP {status})") from None


@contextmanager
def anonymous(method: str, name: str, headers: dict[str, str] | None = None) -> Iterator[http.client.HTTPResponse]:
    require(PARQUET.fullmatch(name) or IMAGE.fullmatch(name), "Noncanonical blob path")
    connection = http.client.HTTPSConnection(HOST, timeout=60)
    try:
        connection.request(method, f"/{CONTAINER}/{name}", headers={"x-ms-version": "2023-11-03", **(headers or {})})
        with connection.getresponse() as response:
            yield response
    finally:
        connection.close()


@dataclass
class Blob:
    """A published object and everything an anonymous reader must observe for it."""

    name: str
    sha256: str
    magic: bytes
    size: int | None = None
    etag: str | None = None
    meta: dict[str, str] = field(default_factory=dict)
    data: bytes | None = None

    @property
    def url(self) -> str:
        return public_url(self.name)

    def verify_public(self, *, allow_missing: bool = False) -> bool:
        """Anonymous HEAD, conditional range and full conditional read must all agree with this blob."""
        with anonymous("HEAD", self.name) as response:
            if allow_missing and response.status == 404:
                return False
            require(response.status == 200 and not response.getheader("Content-Encoding"), "Anonymous HEAD failed")
            etag = response.getheader("ETag")
            size = int(response.getheader("Content-Length", "-1"))
            require(strong(etag) and (self.etag is None or etag == self.etag), "Public ETag mismatch")
            require(len(self.magic) <= size <= 8 << 30 and (self.size is None or size == self.size),
                    "Public size mismatch")
            require(all(response.getheader("x-ms-meta-" + k) == v for k, v in self.meta.items()),
                    "Blob metadata mismatch")
            mime = "image/png" if self.magic == PNG_MAGIC else "application/vnd.apache.parquet"
            require(response.getheader("Content-Type") == mime, "Unexpected public content type")
        assert etag is not None
        end = len(self.magic) - 1
        with anonymous("GET", self.name, {"If-Match": etag, "Range": f"bytes=0-{end}"}) as response:
            require(response.status == 206 and response.getheader("ETag") == etag
                    and response.getheader("Content-Range") == f"bytes 0-{end}/{size}"
                    and response.read(end + 2) == self.magic, "Anonymous conditional range failed")
        with anonymous("GET", self.name, {"If-Match": etag}) as response:
            require(response.status == 200 and response.getheader("ETag") == etag
                    and int(response.getheader("Content-Length", "-1")) == size, "Anonymous conditional read failed")
            digest, read = hashlib.sha256(), 0
            while chunk := response.read(1 << 20):
                read += len(chunk)
                require(read <= size, "Oversize public response")
                digest.update(chunk)
            require(read == size and digest.hexdigest() == self.sha256, "Public SHA-256 mismatch")
        self.etag = etag
        return True

    def require_current(self) -> None:
        with anonymous("HEAD", self.name, {"If-Match": self.etag or ""}) as response:
            require(response.status == 200 and response.getheader("ETag") == self.etag, "Snapshot superseded")
