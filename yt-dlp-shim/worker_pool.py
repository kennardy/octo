"""Persistent worker pool for yt-dlp metadata/URL-resolve calls.

Spawning a fresh Python interpreter + importing yt_dlp + solving YouTube's player JS
on every /search, /facts, and /stream resolve adds 1-3 s of pure startup overhead.
This module keeps a small pool of long-lived Python worker subprocesses that import
yt_dlp once and reuse YoutubeDL instances (preserving HTTP keep-alive connections
and in-memory player caches) while still giving every call a hard process-kill
timeout and clean reload after yt-dlp self-updates or cache purges.

Read-only metadata/resolve calls use the pool; /download (with progress streaming),
--version, and -U self-update stay on direct subprocess runs. If yt_dlp cannot be
imported or its internal API ever changes, WorkerUnavailable is raised so app.py
falls back transparently to subprocess.run.
"""
from __future__ import annotations

import atexit
from collections import OrderedDict
import io
import json
import logging
import os
import subprocess
import sys
import threading
import time
from typing import Optional
import zipfile

log = logging.getLogger("ytdlp-shim.pool")

# Recycle each worker after this many calls so long-running containers never leak RAM.
MAX_REQUESTS_PER_WORKER = int(os.environ.get("YTDLP_WORKER_MAX_CALLS", "200"))
# Maximum cached YoutubeDL option profiles inside one worker process.
_MAX_YDL_PROFILES = 6
# Startup handshake timeout for spawning a fresh worker.
_STARTUP_TIMEOUT_SEC = float(os.environ.get("YTDLP_WORKER_STARTUP_SEC", "20"))


class WorkerUnavailable(Exception):
    """The worker pool cannot serve this binary/call; caller should fall back to subprocess.run."""


def is_importable_ytdlp(source_path: str) -> bool:
    """True when `source_path` is an unpacked yt-dlp folder or a real yt-dlp zipapp."""
    if not source_path:
        return False
    if os.path.isdir(source_path):
        return os.path.isfile(os.path.join(source_path, "yt_dlp", "__init__.py"))
    if os.path.isfile(source_path) and zipfile.is_zipfile(source_path):
        try:
            with zipfile.ZipFile(source_path, "r") as zf:
                return "yt_dlp/__init__.py" in zf.namelist()
        except (OSError, zipfile.BadZipFile):
            return False
    return False


class _Worker:
    """One persistent Python subprocess executing yt_dlp calls over newline-delimited JSON."""

    def __init__(self, source_path: str, generation: int):
        self.source_path = source_path
        self.generation = generation
        self.calls = 0
        self.dead = False
        script = os.path.abspath(__file__)
        self.proc = subprocess.Popen(
            [sys.executable, script, "--worker", source_path],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self._wait_ready()

    def _wait_ready(self) -> None:
        timed_out = threading.Event()

        def expire() -> None:
            if self.proc.poll() is None:
                timed_out.set()
                self.proc.kill()

        timer = threading.Timer(_STARTUP_TIMEOUT_SEC, expire)
        timer.start()
        try:
            assert self.proc.stdout is not None
            line = self.proc.stdout.readline()
        finally:
            timer.cancel()
        if timed_out.is_set() or not line:
            err = self._drain_stderr()
            self.kill()
            raise WorkerUnavailable(f"worker failed to start ({err[:200]})")
        try:
            hello = json.loads(line)
        except json.JSONDecodeError as exc:
            self.kill()
            raise WorkerUnavailable(f"worker bad handshake: {exc}") from exc
        if not hello.get("ready"):
            self.kill()
            raise WorkerUnavailable(hello.get("error") or "worker not ready")

    def _drain_stderr(self) -> str:
        if self.proc.stderr is None:
            return ""
        try:
            if self.proc.poll() is not None:
                return self.proc.stderr.read().strip()
        except OSError:
            pass
        return ""

    def execute(self, args: list[str], timeout: float) -> subprocess.CompletedProcess:
        if self.dead or self.proc.poll() is not None:
            self.dead = True
            raise WorkerUnavailable("worker exited before call")
        assert self.proc.stdin is not None and self.proc.stdout is not None
        payload = json.dumps({"args": args}) + "\n"
        timed_out = threading.Event()

        def expire() -> None:
            if self.proc.poll() is None:
                timed_out.set()
                self.proc.kill()

        timer = threading.Timer(timeout, expire)
        timer.start()
        try:
            try:
                self.proc.stdin.write(payload)
                self.proc.stdin.flush()
                line = self.proc.stdout.readline()
            except OSError as exc:
                self.kill()
                if timed_out.is_set():
                    raise subprocess.TimeoutExpired(args, timeout) from exc
                raise WorkerUnavailable(f"worker pipe broke: {exc}") from exc
        finally:
            timer.cancel()

        if timed_out.is_set():
            self.kill()
            raise subprocess.TimeoutExpired(args, timeout)
        if not line:
            self.kill()
            raise WorkerUnavailable("worker closed stdout unexpectedly")
        try:
            reply = json.loads(line)
        except json.JSONDecodeError as exc:
            self.kill()
            raise WorkerUnavailable(f"worker bad json: {exc}") from exc
        if reply.get("fatal"):
            self.kill()
            raise WorkerUnavailable(reply.get("error") or "worker fatal error")
        self.calls += 1
        return subprocess.CompletedProcess(
            args=args,
            returncode=int(reply.get("rc", 1)),
            stdout=reply.get("stdout", ""),
            stderr=reply.get("stderr", ""),
        )

    def kill(self) -> None:
        self.dead = True
        try:
            if self.proc.stdin:
                self.proc.stdin.close()
        except OSError:
            pass
        try:
            if self.proc.poll() is None:
                self.proc.kill()
            self.proc.wait(timeout=2)
        except (OSError, subprocess.TimeoutExpired):
            pass
        for stream in (self.proc.stdout, self.proc.stderr):
            if stream:
                try:
                    stream.close()
                except OSError:
                    pass


class WorkerPool:
    """Thread-safe pool of persistent yt_dlp worker processes."""

    def __init__(self, max_workers: int = 5):
        self._max_workers = max(1, max_workers)
        self._lock = threading.Lock()
        self._idle: list[_Worker] = []
        self._generation = 0
        self._source_path: Optional[str] = None
        self._disabled_sources: set[str] = set()
        self._closed = False
        atexit.register(self.close)

    def _checkout(self, source_path: str) -> _Worker:
        with self._lock:
            if self._closed:
                raise WorkerUnavailable("pool closed")
            if source_path in self._disabled_sources:
                raise WorkerUnavailable("source disabled")
            if self._source_path != source_path:
                stale = self._idle
                self._idle = []
                self._source_path = source_path
                self._generation += 1
            else:
                stale = []
            gen = self._generation
            worker = None
            while self._idle:
                cand = self._idle.pop()
                if not cand.dead and cand.proc.poll() is None:
                    worker = cand
                    break
                stale.append(cand)
        for old in stale:
            old.kill()
        if worker is not None:
            return worker
        try:
            return _Worker(source_path, gen)
        except WorkerUnavailable:
            with self._lock:
                self._disabled_sources.add(source_path)
            raise

    def _checkin(self, worker: _Worker) -> None:
        if worker.dead or worker.calls >= MAX_REQUESTS_PER_WORKER or worker.proc.poll() is not None:
            worker.kill()
            return
        discard = False
        with self._lock:
            if (
                self._closed
                or worker.generation != self._generation
                or worker.source_path != self._source_path
                or len(self._idle) >= self._max_workers
            ):
                discard = True
            else:
                self._idle.append(worker)
        if discard:
            worker.kill()

    def run(self, args: list[str], source_path: str, timeout: float = 20.0) -> subprocess.CompletedProcess:
        """Run one yt-dlp invocation in a persistent worker, retrying once on a stale idle worker."""
        if not is_importable_ytdlp(source_path):
            raise WorkerUnavailable("not an importable yt-dlp package")
        last_err: Optional[Exception] = None
        for attempt in range(2):
            worker = self._checkout(source_path)
            reused = worker.calls > 0
            try:
                cp = worker.execute(args, timeout)
                self._checkin(worker)
                return cp
            except subprocess.TimeoutExpired:
                worker.kill()
                raise
            except WorkerUnavailable as exc:
                worker.kill()
                last_err = exc
                if reused and attempt == 0:
                    continue
                raise
        raise last_err or WorkerUnavailable("worker failed")

    def recycle(self) -> None:
        """Drop all idle workers and mark in-flight ones for teardown on return."""
        with self._lock:
            self._generation += 1
            self._disabled_sources.clear()
            stale = self._idle
            self._idle = []
        for worker in stale:
            worker.kill()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            stale = self._idle
            self._idle = []
        for worker in stale:
            worker.kill()


# ---- Worker subprocess entry point ---------------------------------------------------------

_SYSTEM_CONF = "/etc/yt-dlp.conf"


def _file_sig(path: Optional[str]) -> Optional[tuple[float, int]]:
    if not path:
        return None
    try:
        st = os.stat(path)
        return (st.st_mtime, st.st_size)
    except OSError:
        return None


def _with_system_config(args: list[str], conf_path: str = _SYSTEM_CONF) -> list[str]:
    """Ensure yt_dlp.parse_options(args) honors /etc/yt-dlp.conf like the CLI does.

    When parse_options() receives an explicit argv list, yt-dlp skips reading system/user config
    files unless --config-locations is passed explicitly.
    """
    if not conf_path or not os.path.isfile(conf_path):
        return args
    if any(
        a in ("--ignore-config", "--no-config", "--config-locations", "--config-location")
        for a in args
    ):
        return args
    return ["--config-locations", conf_path, *args]


def _run_worker_loop(source_path: str) -> int:
    # Dedicate a private fd for protocol replies so yt_dlp can freely write to stdout/stderr.
    proto_fd = os.dup(1)
    proto_out = os.fdopen(proto_fd, "w", buffering=1)
    # Silence any stray stdout writes during import.
    devnull = open(os.devnull, "w")
    sys.stdout = devnull

    try:
        sys.path.insert(0, source_path)
        import yt_dlp  # type: ignore
        from yt_dlp.utils import DownloadError  # type: ignore
    except Exception as exc:
        proto_out.write(json.dumps({"ready": False, "error": f"import yt_dlp failed: {exc}"}) + "\n")
        proto_out.flush()
        return 1

    proto_out.write(json.dumps({
        "ready": True,
        "version": getattr(getattr(yt_dlp, "version", None), "__version__", ""),
    }) + "\n")
    proto_out.flush()

    ydl_cache: "OrderedDict[str, object]" = OrderedDict()

    def get_ydl(ydl_opts: dict, cache_key: str):
        cached = ydl_cache.get(cache_key)
        if cached is not None:
            ydl_cache.move_to_end(cache_key)
            return cached
        ydl = yt_dlp.YoutubeDL(ydl_opts)
        ydl_cache[cache_key] = ydl
        while len(ydl_cache) > _MAX_YDL_PROFILES:
            _, evicted = ydl_cache.popitem(last=False)
            try:
                evicted.close()
            except Exception:
                pass
        return ydl

    try:
        for raw in sys.stdin:
            raw = raw.strip()
            if not raw:
                continue
            try:
                req = json.loads(raw)
                args = list(req["args"])
            except Exception as exc:
                proto_out.write(json.dumps({"fatal": True, "error": f"bad request: {exc}"}) + "\n")
                proto_out.flush()
                return 1

            out_buf = io.StringIO()
            err_buf = io.StringIO()
            old_stdout, old_stderr = sys.stdout, sys.stderr
            sys.stdout, sys.stderr = out_buf, err_buf
            rc = 0
            try:
                _, _, urls, ydl_opts = yt_dlp.parse_options(_with_system_config(args))
                # Keep config + cookie mtimes in the profile key so editing /etc/yt-dlp.conf or
                # cookies.txt immediately refreshes the YoutubeDL instance.
                cookie_sig = _file_sig(ydl_opts.get("cookiefile"))
                conf_sig = _file_sig(_SYSTEM_CONF)
                profile_key = json.dumps(
                    [ydl_opts, cookie_sig, conf_sig],
                    sort_keys=True,
                    default=repr,
                )
                ydl = get_ydl(ydl_opts, profile_key)
                out_files = getattr(ydl, "_out_files", None)
                if out_files is None:
                    raise RuntimeError("YoutubeDL._out_files missing")
                out_files.out = out_buf
                out_files.screen = out_buf
                out_files.console = err_buf
                out_files.error = err_buf
                ydl._download_retcode = 0
                ydl._num_downloads = 0
                rc = int(ydl.download(urls) or 0)
            except SystemExit as exc:
                code = exc.code
                rc = int(code) if isinstance(code, int) else (0 if code is None else 1)
            except DownloadError as exc:
                if str(exc) and str(exc) not in err_buf.getvalue():
                    err_buf.write(f"ERROR: {exc}\n")
                rc = 1
            except RuntimeError as exc:
                sys.stdout, sys.stderr = old_stdout, old_stderr
                proto_out.write(json.dumps({"fatal": True, "error": str(exc)}) + "\n")
                proto_out.flush()
                return 1
            except Exception as exc:
                err_buf.write(f"ERROR: {exc}\n")
                rc = 1
            finally:
                sys.stdout, sys.stderr = old_stdout, old_stderr

            proto_out.write(json.dumps({
                "rc": rc,
                "stdout": out_buf.getvalue(),
                "stderr": err_buf.getvalue(),
            }) + "\n")
            proto_out.flush()
    finally:
        for ydl in ydl_cache.values():
            try:
                ydl.close()
            except Exception:
                pass
        devnull.close()
    return 0


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--worker":
        sys.exit(_run_worker_loop(sys.argv[2]))
    sys.exit(2)
