"""Strict JSON and file digests for evidence that other stages consume as data."""

import hashlib
import json
from pathlib import Path
from typing import Any

from ivm_bench.domain.errors import IvmBenchError, require


def decode_json(text: str) -> Any:
    def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            require(key not in result, "Duplicate JSON key")
            result[key] = value
        return result

    def non_finite(_: str) -> Any:
        raise IvmBenchError("Non-finite JSON number")

    try:
        return json.loads(text, object_pairs_hook=unique, parse_constant=non_finite)
    except json.JSONDecodeError:
        raise IvmBenchError("Malformed JSON document") from None


def json_object(text: str) -> dict[str, Any]:
    result = decode_json(text)
    require(isinstance(result, dict), "Expected a JSON object")
    return result


def read_bounded(path: Path, limit: int) -> bytes:
    require(not path.is_symlink() and path.is_file() and path.stat().st_size <= limit,
            f"Missing, linked or oversized file: {path.name}")
    return path.read_bytes()


def read_json_object(path: Path, limit: int = 16 << 20) -> dict[str, Any]:
    return json_object(read_bounded(path, limit).decode("utf-8"))


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def file_sha256(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as file:
        while chunk := file.read(1 << 20):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def evidence_id(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()
