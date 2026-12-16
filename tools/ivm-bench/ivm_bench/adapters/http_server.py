"""Serve one local Parquet file like the public container does, for a local site render."""

import hashlib
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import TracebackType

RANGE = re.compile(r"bytes=(\d+)-(\d*)")


class ParquetServer:
    """HEAD/GET with a strong ETag, byte ranges and If-Match on 127.0.0.1, as DuckDB-Wasm expects."""

    def __init__(self, path: Path) -> None:
        data = path.read_bytes()
        etag = f'"{hashlib.sha256(data).hexdigest()}"'
        name = path.name

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_: object) -> None:
                pass

            def _headers(self, status: int, length: int, extra: dict[str, str]) -> None:
                self.send_response(status)
                for key, value in {
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Expose-Headers": "ETag, Content-Range, Content-Length, Accept-Ranges",
                    "Accept-Ranges": "bytes", "ETag": etag, "Content-Length": str(length),
                    "Content-Type": "application/vnd.apache.parquet", "Cache-Control": "no-store", **extra,
                }.items():
                    self.send_header(key, value)
                self.end_headers()

            def _serve(self, body: bool) -> None:
                if self.path.split("?", 1)[0] != f"/{name}":
                    self.send_error(404)
                    return
                if self.headers.get("If-Match", etag) not in (etag, "*"):
                    self.send_error(412)
                    return
                match = RANGE.fullmatch(self.headers.get("Range", ""))
                if match and int(match[1]) < len(data):
                    start, end = int(match[1]), min(int(match[2] or len(data) - 1), len(data) - 1)
                    chunk = data[start:end + 1]
                    self._headers(206, len(chunk), {"Content-Range": f"bytes {start}-{end}/{len(data)}"})
                else:
                    chunk = data
                    self._headers(200, len(chunk), {})
                if body:
                    self.wfile.write(chunk)

            def do_HEAD(self) -> None:
                self._serve(False)

            def do_GET(self) -> None:
                self._serve(True)

            def do_OPTIONS(self) -> None:
                self._headers(204, 0, {"Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                                       "Access-Control-Allow-Headers": "Range, If-Match"})

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}/{name}"
        self.etag = etag
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> "ParquetServer":
        self._thread.start()
        return self

    def __exit__(self, *_: type[BaseException] | BaseException | TracebackType | None) -> None:
        self._server.shutdown()
        self._server.server_close()
