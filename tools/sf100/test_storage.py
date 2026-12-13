import base64
import hashlib
import io
import json
import os
import tempfile
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from azure.core import MatchConditions
from azure.core.exceptions import ResourceExistsError, ResourceModifiedError
from PIL import Image

import storage as s


HEAD, ETAG = "a" * 40, '"0xABA"'


class Storage(unittest.TestCase):
    def test_only_supported_settings_reach_the_publisher(self):
        key = base64.b64encode(bytes(64)).decode()
        source = f"{s.NAME}=ivmbench\n{s.DEST}={s.CONTAINER}\n{s.KEY}='{key}'\nIGNORED=$(not-evaluated)\n"
        for text, ok in [(source, True), (source.replace(s.CONTAINER, "parquet"), False),
                         (source + f"{s.KEY}=other", False), (source.replace(key, "bad-value"), False)]:
            with self.subTest(ok=ok), patch.dict(os.environ, {"BASE64_ENV": base64.b64encode(text.encode()).decode()}):
                if ok:
                    self.assertEqual(set(s.storage_settings()), {s.NAME, s.KEY, s.DEST})
                else:
                    with self.assertRaisesRegex(ValueError, "Invalid benchmark storage settings"):
                        s.storage_settings()

    def test_cleanup_checks_time_path_metadata_and_conditional_version(self):
        now = datetime.now(timezone.utc)
        meta = dict(producer=s.PRODUCER, run_id="10", run_attempt="1", role="pr")
        def obj(name, days=31, etag=ETAG, **changes):
            return SimpleNamespace(name=name, last_modified=now-timedelta(days=days), etag=etag, metadata={**meta, **changes})
        parquet = HEAD + ".parquet"
        img = f"{HEAD}.10.1.pr.png"
        blobs = [obj(parquet), obj(img, etag="0xBAB"), obj(parquet, days=30), obj(img, days=3),
                 obj(parquet, producer="other"), obj(img, run_attempt="2"), obj("sf100/" + parquet),
                 obj("_server.parquet"), obj(HEAD + ".main.png"), obj(f"images/{HEAD}/10-1/pr.png"),
                 obj(HEAD + ".manifest.json"), obj(img.replace("pr.png", "comparison.png"))]
        container = Mock(); container.list_blobs.return_value = blobs
        race = ResourceModifiedError("changed"); race.status_code = 412
        container.delete_blob.side_effect = [race, None]
        s.cleanup(container, now)
        self.assertEqual([(c.args[0], c.kwargs) for c in container.delete_blob.call_args_list], [
            (parquet, dict(etag=ETAG, match_condition=MatchConditions.IfNotModified)),
            (img, dict(etag='"0xBAB"', match_condition=MatchConditions.IfNotModified))])

    def test_receipts_pin_both_exports_before_writing(self):
        out = io.BytesIO(); Image.new("RGB", (6, 4), "#246").save(out, "PNG"); data = out.getvalue()
        report = dict(comparison_id="10.1", parquet_sha256="f" * 64, site_sha="c" * 40,
                      main=dict(sha=HEAD, execution_id="10.1.main"), pr=dict(sha=HEAD, execution_id="10.1.pr"))
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            for role in ("main", "pr"):
                receipt = dict(role=role, **report[role], comparison_id="10.1", parquet_sha256="f" * 64,
                               parquet_etag=ETAG, png_sha256=hashlib.sha256(data).hexdigest(), width=6, height=4, renderer_commit_sha="c" * 40)
                (path / f"{role}.png").write_bytes(data); (path / f"{role}.json").write_text(json.dumps(receipt))
            parquet, assets = s.bundle(path, report, HEAD, "10", "1", ETAG)
            self.assertEqual(parquet.etag, ETAG)
            self.assertNotEqual(assets[0].meta["receipt_sha256"], assets[1].meta["receipt_sha256"])
            for key, wrong in (("execution_id", "10.1.main"), ("parquet_etag", '"another"'),
                               ("width", 7), ("renderer_commit_sha", HEAD)):
                (path / "pr.json").write_text(json.dumps({**receipt, key: wrong}))
                with self.assertRaisesRegex(ValueError, "receipt mismatch"):
                    s.bundle(path, report, HEAD, "10", "1", ETAG)
            (path / "pr.png").write_bytes(data[:-11])
            with self.assertRaises((ValueError, OSError, SyntaxError)):
                s.bundle(path, report, HEAD, "10", "1", ETAG)

    def test_conditional_create_requires_exact_readback_even_on_conflict(self):
        img = s.Blob(f"{HEAD}.10.1.pr.png", "f" * 64, s.PNG, data=b"image")
        container = Mock(); conflict = ResourceExistsError("already present"); conflict.status_code = 409
        container.upload_blob.side_effect = conflict
        @contextmanager
        def client():
            yield container
        with patch.object(s, "client", client), patch.object(s, "verify", side_effect=ValueError("different bytes")):
            with self.assertRaisesRegex(ValueError, "different bytes"):
                s.publish_missing([img])
        self.assertFalse(container.upload_blob.call_args.kwargs["overwrite"])

    def test_public_readback_pins_ranges_and_rejects_different_full_bytes(self):
        data = b"PAR1payload"
        blob = s.Blob(HEAD + ".parquet", hashlib.sha256(data).hexdigest(), b"PAR1", len(data))
        calls = []
        @contextmanager
        def serve(method, name, headers=None):
            calls.append((method, headers))
            part = bool(headers and "Range" in headers)
            body = data[:4] if part else data[:-1] + b"!"
            response = io.BytesIO(body)
            response.status = 206 if part else 200
            response.getheader = {"Content-Type": "application/vnd.apache.parquet", "Content-Length": str(len(body)),
                                  "ETag": ETAG, "Content-Range": f"bytes 0-3/{len(data)}"}.get
            yield response
        with patch.object(s, "anonymous", serve), self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            s.verify(blob)
        self.assertEqual(calls, [("HEAD", None), ("GET", {"If-Match": ETAG, "Range": "bytes=0-3"}),
                                 ("GET", {"If-Match": ETAG})])
