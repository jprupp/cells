from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from cells.api import CellsAPI, UnixHTTPServer

STATIC_DIR = Path(__file__).resolve().parent / "static"

STATIC_FILES: dict[str, tuple[str, str]] = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.css": ("app.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "application/javascript; charset=utf-8"),
}


def make_web_handler(api: CellsAPI):
    class WebHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"

        def log_message(self, *_a) -> None:
            return

        def _send_bytes(self, code: int, body: bytes, content_type: str, *, head_only: bool = False) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            if not head_only:
                self.wfile.write(body)

        def _json(self, code: int, obj: object, *, head_only: bool = False) -> None:
            self._send_bytes(
                code,
                json.dumps(obj).encode("utf-8"),
                "application/json; charset=utf-8",
                head_only=head_only,
            )

        def do_HEAD(self) -> None:  # noqa: N802
            self._dispatch(head_only=True)

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch(head_only=False)

        def do_POST(self) -> None:  # noqa: N802
            self._json(405, {"error": "read-only monitoring endpoint"})

        def do_PUT(self) -> None:  # noqa: N802
            self._json(405, {"error": "read-only monitoring endpoint"})

        def do_DELETE(self) -> None:  # noqa: N802
            self._json(405, {"error": "read-only monitoring endpoint"})

        def _dispatch(self, *, head_only: bool) -> None:
            try:
                parsed = urlparse(self.path)
                qs = parse_qs(parsed.query)
                p = parsed.path
                # Support both /... (nginx stripped /cells/) and /cells/... (direct)
                if p == "/cells":
                    p = "/"
                elif p.startswith("/cells/"):
                    p = p[len("/cells"):]

                if p in STATIC_FILES:
                    fname, ctype = STATIC_FILES[p]
                    fpath = STATIC_DIR / fname
                    if not fpath.is_file():
                        return self._json(404, {"error": "asset missing"}, head_only=head_only)
                    return self._send_bytes(200, fpath.read_bytes(), ctype, head_only=head_only)

                if p == "/v1/overview":
                    return self._json(200, api.overview(), head_only=head_only)
                if p == "/v1/jobs":
                    state = qs.get("state", [None])[0]
                    limit = max(1, min(500, int(qs.get("limit", ["150"])[0])))
                    return self._json(200, api.db.list_jobs(state=state, limit=limit), head_only=head_only)
                if p == "/v1/workers":
                    limit = max(1, min(1000, int(qs.get("samples", ["240"])[0])))
                    return self._json(200, api._host_views(sample_limit=limit), head_only=head_only)
                if p == "/v1/cache":
                    return self._json(200, api.cache_info(), head_only=head_only)

                parts = [unquote(x) for x in p.strip("/").split("/") if x]
                if len(parts) == 4 and parts[0] == "v1" and parts[1] == "jobs" and parts[3] == "logs":
                    job_id = parts[2]
                    job = api.db.get_job(job_id)
                    if not job:
                        return self._json(404, {"error": "not found"}, head_only=head_only)
                    stream = qs.get("stream", ["job"])[0]
                    offset = max(0, int(qs.get("offset", ["0"])[0]))
                    fname = {"job": "job.log", "console": "console.log", "stderr": "qemu.stderr"}.get(
                        stream, "job.log"
                    )
                    logp = api.paths.job_store(job_id) / fname
                    data = logp.read_bytes() if logp.is_file() else b""
                    chunk = data[offset:]
                    return self._json(
                        200,
                        {
                            "job_id": job_id,
                            "stream": stream,
                            "state": job["state"],
                            "offset": offset,
                            "next_offset": offset + len(chunk),
                            "data": chunk.decode("utf-8", errors="replace"),
                        },
                        head_only=head_only,
                    )
                if len(parts) == 3 and parts[0] == "v1" and parts[1] == "jobs":
                    detail = api.job_detail(parts[2])
                    if not detail:
                        return self._json(404, {"error": "not found"}, head_only=head_only)
                    return self._json(200, detail, head_only=head_only)

                self._json(404, {"error": "not found"}, head_only=head_only)
            except Exception as e:
                self._json(500, {"error": str(e)}, head_only=head_only)

    return WebHandler


def serve_web_unix(sock_path: Path, api: CellsAPI) -> UnixHTTPServer:
    return UnixHTTPServer(sock_path, make_web_handler(api), mode=0o660)
