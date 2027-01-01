from __future__ import annotations

import argparse
import http.client
import json
import os
import random
import socket
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

from cells import DEFAULT_SOCKET
from cells.blobs import hash_bundle_files, sha256_file
from cells.db import TERMINAL
from cells.remote_runner import safe_extract_tar
from cells.schema import parse_job_toml


def _client_config() -> dict[str, Any]:
    cfg_root = Path(os.environ.get("XDG_CONFIG_HOME") or (Path.home() / ".config"))
    cfg_path = cfg_root / "cells" / "client.toml"
    if not cfg_path.is_file():
        return {}
    try:
        data = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _socket_path() -> Path:
    if "CELLS_SOCKET" in os.environ:
        return Path(os.environ["CELLS_SOCKET"])
    cfg_sock = _client_config().get("socket")
    if isinstance(cfg_sock, str) and cfg_sock:
        return Path(cfg_sock).expanduser()
    return Path(str(DEFAULT_SOCKET))


_WAS_LOCAL = False


def _is_local() -> bool:
    global _WAS_LOCAL
    if _socket_path().exists():
        _WAS_LOCAL = True
        return True
    if _WAS_LOCAL or "CELLS_SOCKET" in os.environ:
        return True
    return False


def _ssh_host() -> str:
    env_host = os.environ.get("CELLS_SSH", "").strip()
    if env_host:
        return env_host
    cfg_host = _client_config().get("ssh_host")
    if isinstance(cfg_host, str) and cfg_host.strip():
        return cfg_host.strip()
    raise SystemExit(
        f"cells: local socket {_socket_path()} not found and no remote hub configured "
        "(set CELLS_SSH=<host> or ssh_host in ~/.config/cells/client.toml)"
    )


def _ssh_cmd(*remote_args: str) -> list[str]:
    ctl_dir = Path.home() / ".cache" / "cells"
    ctl_dir.mkdir(parents=True, exist_ok=True)
    ctl_path = str(ctl_dir / "ssh-%C.sock")
    return [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=15",
        "-o",
        "ControlMaster=auto",
        "-o",
        f"ControlPath={ctl_path}",
        "-o",
        "ControlPersist=60",
        _ssh_host(),
        *remote_args,
    ]


def _run_ssh_retry(cmd: list[str], *, input_text: str | None = None, text: bool = True) -> subprocess.CompletedProcess:
    delays = (0.3, 0.8, 1.5)
    last: subprocess.CompletedProcess | None = None
    for attempt in range(len(delays) + 1):
        r = subprocess.run(cmd, input=input_text, text=text, capture_output=True)
        if r.returncode != 255 or attempt == len(delays):
            return r
        last = r
        time.sleep(delays[attempt] + random.uniform(0.0, 0.25))
    assert last is not None
    return last


def _unix_conn() -> http.client.HTTPConnection:
    conn = http.client.HTTPConnection("localhost", timeout=120)
    conn.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    conn.sock.connect(str(_socket_path()))
    return conn


def _request(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
    if not _is_local():
        payload = json.dumps({"method": method, "path": path, "body": body})
        r = _run_ssh_retry(_ssh_cmd("cells", "--local-json"), input_text=payload, text=True)
        if r.returncode != 0:
            raise SystemExit(r.stderr.strip() or r.stdout.strip() or f"ssh failed ({r.returncode})")
        out = json.loads(r.stdout)
        return int(out["status"]), out["body"]
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    deadline = time.monotonic() + 20.0
    delay = 0.25
    while True:
        try:
            conn = _unix_conn()
        except (FileNotFoundError, ConnectionRefusedError, ConnectionResetError, BrokenPipeError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 1.5, 2.0)
            continue
        try:
            conn.request(method, path, body=data, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            try:
                return resp.status, json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                return resp.status, {"raw": raw.decode("utf-8", errors="replace")}
        except (ConnectionResetError, BrokenPipeError, http.client.RemoteDisconnected, TimeoutError):
            if method != "GET" or time.monotonic() >= deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 1.5, 2.0)
        finally:
            conn.close()


def _upload_blob_local(sha: str, src_path: Path) -> None:
    size = src_path.stat().st_size
    conn = _unix_conn()
    try:
        conn.putrequest("PUT", f"/v1/blobs/{sha}")
        conn.putheader("Content-Type", "application/octet-stream")
        conn.putheader("Content-Length", str(size))
        conn.endheaders()
        with src_path.open("rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                conn.send(chunk)
        resp = conn.getresponse()
        body = resp.read()
        if resp.status >= 400:
            raise SystemExit(f"blob upload failed ({resp.status}): {body.decode(errors='replace')}")
    finally:
        conn.close()


def _upload_blob(sha: str, src_path: Path) -> None:
    if _is_local():
        _upload_blob_local(sha, src_path)
        return
    size = src_path.stat().st_size
    delays = (0.3, 0.8, 1.5)
    for attempt in range(len(delays) + 1):
        with src_path.open("rb") as f:
            r = subprocess.run(
                _ssh_cmd("cells", "--local-upload-blob", sha, str(size)),
                stdin=f,
                capture_output=True,
            )
        if r.returncode == 0:
            return
        if r.returncode != 255 or attempt == len(delays):
            raise SystemExit(r.stderr.decode(errors="replace").strip() or "remote blob upload failed")
        time.sleep(delays[attempt] + random.uniform(0.0, 0.25))


def _prepare_bundle(bundle_dir: Path, job_id: str | None = None) -> tuple[str, dict[str, Path], dict[str, str]]:
    mp = bundle_dir / "job.toml"
    if not mp.is_file():
        raise SystemExit(f"missing job.toml in {bundle_dir}")
    toml_text = mp.read_text(encoding="utf-8")
    parse_job_toml(toml_text, bundle_dir=bundle_dir)
    hashes = hash_bundle_files(bundle_dir, skip=frozenset({"job.toml"}))
    sha_to_path: dict[str, Path] = {}
    for rel, sha in hashes.items():
        sha_to_path.setdefault(sha, bundle_dir / rel)
    return toml_text, sha_to_path, hashes


def _upload_missing_blobs(sha_to_path: dict[str, Path]) -> None:
    if not sha_to_path:
        return
    code, present = _request("POST", "/v1/has-blobs", {"sha256": list(sha_to_path.keys())})
    if code >= 400:
        raise SystemExit(f"has-blobs failed: {present}")
    for sha, path in sha_to_path.items():
        if not present.get(sha):
            _upload_blob(sha, path)


def _follow_job(job_id: str, *, stream_logs: bool) -> int:
    offset = 0
    while True:
        if stream_logs:
            code, body = _request("GET", f"/v1/jobs/{quote(job_id)}/logs?{urlencode({'stream': 'job', 'offset': offset})}")
            if code < 400:
                if body.get("data"):
                    sys.stdout.write(body["data"])
                    sys.stdout.flush()
                offset = int(body.get("next_offset", offset))
                state = body.get("state")
            else:
                state = None
        else:
            code, body = _request("GET", f"/v1/jobs/{quote(job_id)}")
            state = body.get("state") if code < 400 else None
        if state in TERMINAL:
            if stream_logs:
                # Drain any trailing bytes
                code2, body2 = _request("GET", f"/v1/jobs/{quote(job_id)}/logs?{urlencode({'stream': 'job', 'offset': offset})}")
                if code2 < 400 and body2.get("data"):
                    sys.stdout.write(body2["data"])
                    sys.stdout.flush()
            return 0 if state == "succeeded" else 1
        time.sleep(1.0)


def cmd_submit(args: argparse.Namespace) -> int:
    bundle = Path(args.bundle_dir).resolve()
    toml_text, sha_to_path, blobs = _prepare_bundle(bundle, args.job_id)
    _upload_missing_blobs(sha_to_path)
    code, body = _request(
        "POST",
        "/v1/jobs/submit",
        {"job_toml": toml_text, "blobs": blobs, "job_id": args.job_id},
    )
    if code >= 400:
        print(json.dumps(body) if args.json else body.get("error", body), file=sys.stderr)
        return 1
    jid = body["job_id"]
    if args.json and not (args.wait or args.follow):
        print(json.dumps(body))
    else:
        print(jid, flush=True)
    if args.wait or args.follow:
        return _follow_job(jid, stream_logs=args.follow)
    return 0


def cmd_submit_batch(args: argparse.Namespace) -> int:
    entries: list[dict[str, Any]] = []
    all_blobs: dict[str, Path] = {}
    for d in args.bundle_dirs:
        bundle = Path(d).resolve()
        toml_text, sha_to_path, blobs = _prepare_bundle(bundle)
        all_blobs.update(sha_to_path)
        entries.append({"job_toml": toml_text, "blobs": blobs})
    _upload_missing_blobs(all_blobs)
    code, body = _request("POST", "/v1/jobs/submit-batch", {"jobs": entries})
    if code >= 400:
        print(json.dumps(body) if args.json else body.get("error", body), file=sys.stderr)
        return 1
    ids = body["job_ids"]
    if args.json and not args.wait:
        print(json.dumps(body))
    else:
        for jid in ids:
            print(jid, flush=True)
    if args.wait:
        rc = 0
        for jid in ids:
            if _follow_job(jid, stream_logs=False) != 0:
                rc = 1
        return rc
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    if args.job_id:
        code, body = _request("GET", f"/v1/jobs/{quote(args.job_id)}")
    else:
        qs = f"?{urlencode({'state': args.state})}" if args.state else ""
        code, body = _request("GET", f"/v1/jobs{qs}")
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(body, indent=2))
        return 0
    if isinstance(body, dict):
        print(f"{body['id']}  {body['state']}  host={body.get('host') or '-'}  exit={body.get('exit_code')}  reason={body.get('reason') or '-'}")
    else:
        for j in body:
            print(f"{j['id']:28}  {j['state']:10}  {(j.get('host') or '-'):8}  {j.get('reason') or ''}")
    return 0


def cmd_logs(args: argparse.Namespace) -> int:
    stream = "console" if args.console else ("stderr" if args.stderr else "job")
    offset = 0
    while True:
        code, body = _request(
            "GET",
            f"/v1/jobs/{quote(args.job_id)}/logs?{urlencode({'stream': stream, 'offset': offset})}",
        )
        if code >= 400:
            print(body, file=sys.stderr)
            return 1
        if body.get("data"):
            sys.stdout.write(body["data"])
            sys.stdout.flush()
        offset = int(body.get("next_offset", offset))
        if not args.follow or body.get("state") in TERMINAL:
            return 0
        time.sleep(0.5)


def cmd_outputs(args: argparse.Namespace) -> int:
    dest = Path(args.dest_dir)
    with tempfile.NamedTemporaryFile(prefix="cells-out-", suffix=".tar", delete=False) as tf:
        tmp_tar = Path(tf.name)
    try:
        if _is_local():
            conn = _unix_conn()
            try:
                conn.request("GET", f"/v1/jobs/{quote(args.job_id)}/outputs")
                resp = conn.getresponse()
                if resp.status >= 400:
                    print(resp.read().decode(errors="replace"), file=sys.stderr)
                    return 1
                with tmp_tar.open("wb") as out:
                    for chunk in iter(lambda: resp.read(1 << 20), b""):
                        out.write(chunk)
            finally:
                conn.close()
        else:
            delays = (0.3, 0.8, 1.5)
            for attempt in range(len(delays) + 1):
                with tmp_tar.open("wb") as out:
                    r = subprocess.run(
                        _ssh_cmd("cells", "--local-download-outputs", args.job_id),
                        stdout=out,
                        stderr=subprocess.PIPE,
                    )
                if r.returncode == 0:
                    break
                if r.returncode != 255 or attempt == len(delays):
                    print(r.stderr.decode(errors="replace"), file=sys.stderr)
                    return 1
                time.sleep(delays[attempt] + random.uniform(0.0, 0.25))
        files = safe_extract_tar(tmp_tar, dest)
        print(f"extracted {len(files)} file(s) to {dest}")
        return 0
    finally:
        tmp_tar.unlink(missing_ok=True)


def cmd_workers(args: argparse.Namespace) -> int:
    code, body = _request("GET", "/v1/workers")
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(body, indent=2))
        return 0
    for w in body:
        probe = w.get("probe") or w.get("latest_sample") or {}
        state = "PAUSED" if w.get("paused") else ("UP" if w.get("reachable") else ("DOWN" if w.get("reachable") is False else "IDLE"))
        mem = probe.get("mem_available_mb")
        load = probe.get("load1")
        disk = probe.get("spool_free_gb")
        print(
            f"{w['host']:10}  {state:6}  active={len(w.get('active_jobs') or [])}  "
            f"mem={f'{mem:.0f}MiB' if mem is not None else '-':>10}  "
            f"load={f'{load:.2f}' if load is not None else '-':>6}  "
            f"disk={f'{disk:.1f}GiB' if disk is not None else '-':>9}"
        )
    return 0


def cmd_worker_pause(args: argparse.Namespace) -> int:
    code, body = _request("POST", "/v1/workers/pause", {"host": args.host, "hard": bool(args.hard)})
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    return 0


def cmd_worker_resume(args: argparse.Namespace) -> int:
    code, body = _request("POST", "/v1/workers/resume", {"host": args.host})
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    return 0


def cmd_cancel(args: argparse.Namespace) -> int:
    code, body = _request("POST", f"/v1/jobs/{quote(args.job_id)}/cancel", {})
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    return 0


def cmd_cache_ls(args: argparse.Namespace) -> int:
    code, body = _request("GET", "/v1/cache")
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(body, indent=2))
        return 0
    for r in body.get("refs", []):
        print(f"{r['name']:40}  {r['sha256'][:12]}")
    print(f"({body.get('layer_count', 0)} layers, {body.get('total_bytes', 0) / (1 << 30):.2f} GiB)")
    return 0


def cmd_cache_import(args: argparse.Namespace) -> int:
    src = Path(args.qcow2_path).resolve()
    if not src.is_file():
        print(f"file not found: {src}", file=sys.stderr)
        return 1
    sha = sha256_file(src)
    _upload_missing_blobs({sha: src})
    code, body = _request("POST", "/v1/cache/import", {"name": args.name, "blob_sha256": sha})
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    print(f"{body['name']} -> {body['sha256']}")
    return 0


def cmd_cache_gc(args: argparse.Namespace) -> int:
    code, body = _request("POST", "/v1/cache/gc", {"max_gb": args.max_gb})
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    print(
        f"removed {len(body.get('removed', []))} layer(s), "
        f"{len(body.get('removed_blobs', []))} stale blob(s)"
    )
    return 0


def cmd_cache_rm(args: argparse.Namespace) -> int:
    code, body = _request("DELETE", f"/v1/cache/refs/{quote(args.name, safe='')}")
    if code >= 400:
        print(body, file=sys.stderr)
        return 1
    return 0


def _local_upload_blob_stdin(sha: str, size: int) -> int:
    conn = _unix_conn()
    try:
        conn.putrequest("PUT", f"/v1/blobs/{sha}")
        conn.putheader("Content-Type", "application/octet-stream")
        conn.putheader("Content-Length", str(size))
        conn.endheaders()
        rem = size
        while rem > 0:
            chunk = sys.stdin.buffer.read(min(1 << 20, rem))
            if not chunk:
                return 1
            conn.send(chunk)
            rem -= len(chunk)
        resp = conn.getresponse()
        body = resp.read()
        if resp.status >= 400:
            sys.stderr.write(body.decode(errors="replace") + "\n")
            return 1
        return 0
    finally:
        conn.close()


def _local_download_outputs_stdout(job_id: str) -> int:
    conn = _unix_conn()
    try:
        conn.request("GET", f"/v1/jobs/{quote(job_id)}/outputs")
        resp = conn.getresponse()
        if resp.status >= 400:
            sys.stderr.write(resp.read().decode(errors="replace") + "\n")
            return 1
        for chunk in iter(lambda: resp.read(1 << 20), b""):
            sys.stdout.buffer.write(chunk)
        sys.stdout.buffer.flush()
        return 0
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "--local-json":
        req = json.loads(sys.stdin.read())
        code, body = _request(req["method"], req["path"], req.get("body"))
        print(json.dumps({"status": code, "body": body}))
        return 0
    if len(argv) == 3 and argv[0] == "--local-upload-blob":
        return _local_upload_blob_stdin(argv[1], int(argv[2]))
    if len(argv) == 2 and argv[0] == "--local-download-outputs":
        return _local_download_outputs_stdout(argv[1])

    p = argparse.ArgumentParser(prog="cells")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("submit")
    s.add_argument("bundle_dir")
    s.add_argument("--job-id")
    s.add_argument("--wait", action="store_true")
    s.add_argument("--follow", "-f", action="store_true")
    s.add_argument("--json", action="store_true")
    s.set_defaults(func=cmd_submit)

    sb = sub.add_parser("submit-batch")
    sb.add_argument("bundle_dirs", nargs="+")
    sb.add_argument("--wait", action="store_true")
    sb.add_argument("--json", action="store_true")
    sb.set_defaults(func=cmd_submit_batch)

    st = sub.add_parser("status")
    st.add_argument("job_id", nargs="?")
    st.add_argument("--state")
    st.add_argument("--json", action="store_true")
    st.set_defaults(func=cmd_status)

    lg = sub.add_parser("logs")
    lg.add_argument("job_id")
    lg.add_argument("-f", "--follow", action="store_true")
    lg.add_argument("--console", action="store_true")
    lg.add_argument("--stderr", action="store_true")
    lg.set_defaults(func=cmd_logs)

    outp = sub.add_parser("outputs")
    outp.add_argument("job_id")
    outp.add_argument("dest_dir")
    outp.set_defaults(func=cmd_outputs)

    w = sub.add_parser("workers")
    w.add_argument("--json", action="store_true")
    w.set_defaults(func=cmd_workers)

    wp = sub.add_parser("worker")
    wp_sub = wp.add_subparsers(dest="worker_cmd", required=True)
    pause = wp_sub.add_parser("pause")
    pause.add_argument("host")
    pause.add_argument("--drain", action="store_true")
    pause.add_argument("--hard", action="store_true")
    pause.set_defaults(func=cmd_worker_pause)
    resume = wp_sub.add_parser("resume")
    resume.add_argument("host")
    resume.set_defaults(func=cmd_worker_resume)

    c = sub.add_parser("cancel")
    c.add_argument("job_id")
    c.set_defaults(func=cmd_cancel)

    ca = sub.add_parser("cache")
    ca_sub = ca.add_subparsers(dest="cache_cmd", required=True)
    cls = ca_sub.add_parser("ls")
    cls.add_argument("--json", action="store_true")
    cls.set_defaults(func=cmd_cache_ls)
    cimp = ca_sub.add_parser("import")
    cimp.add_argument("name")
    cimp.add_argument("qcow2_path")
    cimp.set_defaults(func=cmd_cache_import)
    cgc = ca_sub.add_parser("gc")
    cgc.add_argument("--max-gb", type=float, default=None)
    cgc.set_defaults(func=cmd_cache_gc)
    crm = ca_sub.add_parser("rm")
    crm.add_argument("name")
    crm.set_defaults(func=cmd_cache_rm)

    args = p.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
