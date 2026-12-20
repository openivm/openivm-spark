"""The public benchmark container: scoped service SAS, anonymous reads and redacted errors."""

import base64
import hashlib
import http.client
import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qsl

from ivm_bench.domain.errors import IvmBenchError, require

ACCOUNT, CONTAINER = "ivmbench", "parquet-openivm-spark"
HOST = f"{ACCOUNT}.blob.core.windows.net"
BASE_URL = f"https://{HOST}/{CONTAINER}"
# The public site the report links to; the container's CORS rules must admit its reads.
SITE_ORIGIN = "https://openivm.org"
# Every published blob carries this producer marker; retention deletes nothing else.
PRODUCER = "openivm_spark_sf100"
NAME = "BENCHMARK_STORAGE_ACCOUNT_NAME"
DEST = "BENCHMARK_STORAGE_ACCOUNT_CONTAINER_PARQUET_PUBLIC"
SAS = "BENCHMARK_STORAGE_CONTAINER_SAS_URL"
SHA, NUM = r"[a-f0-9]{40}", r"[1-9][0-9]{0,19}"
PARQUET = re.compile(rf"{SHA}\.parquet")
IMAGE = re.compile(rf"({SHA})\.({NUM})\.({NUM})\.(main|pr|diff)\.png")
HISTORY = re.compile(rf"({SHA})\.({NUM})\.({NUM})\.history\.json")
PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
PARQUET_MAGIC = b"PAR1"
JSON_MAGIC = b"{"
PARQUET_LIMIT = 256 << 20  # The paired Node publisher's upload limit.
HISTORY_LIMIT = 8 << 20


def validate_sas(url: str) -> None:
    origin, _, query = url.partition("?")
    require(origin == BASE_URL and re.fullmatch(r"[A-Za-z0-9%&=:./_+-]+", query), "Invalid container URL")
    pairs = parse_qsl(query, keep_blank_values=True, strict_parsing=True, errors="strict", max_num_fields=7)
    params = dict(pairs)
    required = {"sv", "spr", "se", "sr", "sp", "sig"}
    require(len(pairs) == len(params) and params.keys() in (required, required | {"st"})
            and (params["sr"], params["spr"], params["sp"]) == ("c", "https", "rwdl"),
            "Expected an HTTPS-only container service SAS with rwdl")
    require(date.fromisoformat(params["sv"]).isoformat() == params["sv"]
            and len(base64.b64decode(params["sig"], validate=True)) == 32, "Malformed service SAS")

    def utc(value: str) -> datetime:
        require(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d(?::\d\d(?:\.\d{1,7})?)?Z", value),
                "Invalid UTC timestamp")
        return datetime.fromisoformat(value[:-1] + "+00:00")

    now = datetime.now(timezone.utc)
    start, expiry = utc(params["st"]) if "st" in params else now, utc(params["se"])
    require(start <= now < expiry, "Inactive container SAS")
    # Match the publisher's UTC calendar year, including Feb 29 rolling forward to Mar 1.
    latest = start.replace(year=start.year + 1, day=1) + timedelta(days=start.day - 1)
    require(expiry <= latest, "Invalid SAS lifetime")


@dataclass(frozen=True)
class StorageSettings:
    """Only the scoped URL is secret; never pass the dotenv payload to a child process."""

    account: str
    container: str
    sas_url: str = field(repr=False)

    def environment(self) -> dict[str, str]:
        return {NAME: self.account, DEST: self.container, SAS: self.sas_url}

    @classmethod
    def from_environment(cls) -> "StorageSettings":
        try:
            raw = base64.b64decode("".join(os.environ.pop("BASE64_ENV").split()), validate=True).decode("utf-8-sig")
            fields: dict[str, str] = {}
            for line in raw.splitlines():
                name, sep, value = line.strip().removeprefix("export ").partition("=")
                require(name.strip() != "BENCHMARK_STORAGE_ACCOUNT_KEY", "Account keys are not accepted")
                if name not in (NAME, DEST, SAS):
                    continue
                require(sep and name not in fields, "Duplicate or malformed field")
                if value[:1] in ("'", '"') and value[-1:] == value[0]:
                    value = value[1:-1]
                else:
                    require(name != SAS, "Quote the SAS URL")
                fields[name] = value
            require(fields[NAME] == ACCOUNT and fields[DEST] == CONTAINER, "Wrong destination")
            validate_sas(fields[SAS])
            return cls(fields[NAME], fields[DEST], fields[SAS])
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
    """Do not include request URLs or Azure response bodies in errors."""
    from azure.core.exceptions import AzureError
    from azure.storage.blob import ContainerClient

    try:
        with ContainerClient.from_container_url(settings.sas_url, logging_enable=False) as client:
            yield client
    except (AzureError, ValueError, OSError) as error:
        # Authentication errors can include the signed string: never surface the message.
        status = getattr(error, "status_code", None)
        raise IvmBenchError(f"Azure storage operation failed: {type(error).__name__} (HTTP {status})") from None


@contextmanager
def anonymous(method: str, name: str, headers: dict[str, str] | None = None) -> Iterator[http.client.HTTPResponse]:
    require(PARQUET.fullmatch(name) or IMAGE.fullmatch(name) or HISTORY.fullmatch(name), "Noncanonical blob path")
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

    @property
    def content_type(self) -> str:
        return {PARQUET_MAGIC: "application/vnd.apache.parquet", PNG_MAGIC: "image/png",
                JSON_MAGIC: "application/json"}[self.magic]

    def verify_public(self, *, allow_missing: bool = False) -> bool:
        """Anonymous HEAD, conditional range and full conditional read must all agree with this blob."""
        with anonymous("HEAD", self.name) as response:
            if allow_missing and response.status == 404:
                return False
            require(response.status == 200 and not response.getheader("Content-Encoding"), "Anonymous HEAD failed")
            etag = response.getheader("ETag")
            size = int(response.getheader("Content-Length", "-1"))
            require(strong(etag) and (self.etag is None or etag == self.etag), "Public ETag mismatch")
            limit = {JSON_MAGIC: HISTORY_LIMIT, PARQUET_MAGIC: PARQUET_LIMIT, PNG_MAGIC: 32 << 20}[self.magic]
            require(len(self.magic) <= size <= limit and (self.size is None or size == self.size),
                    "Public size mismatch")
            require(all(response.getheader("x-ms-meta-" + k) == v for k, v in self.meta.items()),
                    "Blob metadata mismatch")
            require(response.getheader("Content-Type") == self.content_type, "Unexpected public content type")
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
            document = bytearray() if self.magic == JSON_MAGIC else None
            while chunk := response.read(1 << 20):
                read += len(chunk)
                require(read <= size, "Oversize public response")
                digest.update(chunk)
                if document is not None:
                    document.extend(chunk)
            require(read == size and digest.hexdigest() == self.sha256, "Public SHA-256 mismatch")
            if document is not None:
                self.data = bytes(document)
        self.etag = etag
        return True

    def require_current(self) -> None:
        with anonymous("HEAD", self.name, {"If-Match": self.etag or ""}) as response:
            require(response.status == 200 and response.getheader("ETag") == self.etag, "Snapshot superseded")
