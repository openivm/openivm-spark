"""Delete only this producer's own snapshots, history and exports after 30 days."""

import re
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from typing import Any

from ivm_bench.adapters.storage import (HISTORY, IMAGE, NUM, PARQUET, PRODUCER, StorageSettings, canonical_etag,
                                        container_client, strong)
from ivm_bench.domain.comparison import is_digest
from ivm_bench.domain.errors import require

RETENTION = timedelta(days=30)


def owned(name: str, meta: dict[str, str] | None) -> bool:
    """Only blobs whose name and producer metadata both identify one of this workflow's attempts."""
    if not meta or meta.get("producer") != PRODUCER or not all(
            re.fullmatch(NUM, meta.get(key, "")) for key in ("run_id", "run_attempt")):
        return False
    if match := IMAGE.fullmatch(name):
        return match.groups()[1:] == (meta["run_id"], meta["run_attempt"], meta.get("role"))
    if match := HISTORY.fullmatch(name):
        return (match.groups() == (meta.get("pr_sha"), meta["run_id"], meta["run_attempt"])
                and meta.get("role") == "history" and is_digest(meta.get("sha256"))
                and is_digest(meta.get("parquet_sha256")))
    return bool(PARQUET.fullmatch(name))


class RetentionPolicy:
    def __init__(self, settings: StorageSettings, now: datetime | None = None) -> None:
        self.settings = settings
        self.cutoff = (now or datetime.now(timezone.utc)) - RETENTION

    def expired(self, container: Any) -> Iterator[Any]:
        for blob in container.list_blobs(include=["metadata"]):
            if owned(blob.name, blob.metadata) and blob.last_modified < self.cutoff:
                yield blob

    def apply(self, *, dry_run: bool) -> list[str]:
        """Each deletion is conditional on the listed ETag, so a concurrent republish is never removed."""
        from azure.core import MatchConditions
        from azure.core.exceptions import ResourceModifiedError, ResourceNotFoundError

        removed = []
        with container_client(self.settings) as container:
            for blob in self.expired(container):
                etag = canonical_etag(blob.etag)
                require(strong(etag), "Missing strong list ETag for owned blob")
                if not dry_run:
                    try:
                        container.delete_blob(blob.name, etag=etag, match_condition=MatchConditions.IfNotModified)
                    except (ResourceNotFoundError, ResourceModifiedError) as error:
                        if error.status_code not in (404, 412):
                            raise
                        continue
                removed.append(blob.name)
        return removed
