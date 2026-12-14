"""Persistent yt-dlp worker pool: warm reuse, hard timeout kill + respawn, recycle, and fallback."""
import os
import subprocess
import sys
import textwrap

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

worker_pool = pytest.importorskip("worker_pool")


def _make_fake_ytdlp_pkg(tmp_path, version="1.0", sleep_on_url=None):
    pkg = tmp_path / "yt_dlp"
    pkg.mkdir()
    (pkg / "utils.py").write_text(
        "class DownloadError(Exception):\n    pass\n",
        encoding="utf-8",
    )
    (pkg / "version.py").write_text(
        f"__version__ = {version!r}\n",
        encoding="utf-8",
    )
    (pkg / "__init__.py").write_text(
        textwrap.dedent(f"""\
            import os, sys, time
            from . import version
            from .utils import DownloadError

            class _OutFiles:
                def __init__(self):
                    self.out = sys.stdout
                    self.screen = sys.stdout
                    self.console = sys.stderr
                    self.error = sys.stderr

            def parse_options(argv=None):
                urls = [a for a in (argv or []) if not a.startswith("-")]
                return (None, None, urls, {{"quiet": True}})

            class YoutubeDL:
                def __init__(self, opts):
                    self.opts = opts
                    self._out_files = _OutFiles()
                    self._download_retcode = 0
                    self._num_downloads = 0
                    self._calls = 0

                def download(self, urls):
                    self._calls += 1
                    for u in urls:
                        if u == "sleep":
                            time.sleep({sleep_on_url or 5.0})
                        elif u == "fail":
                            raise DownloadError("unavailable")
                        self._out_files.out.write(f"{{os.getpid()}}:{{self._calls}}:{{version.__version__}}:{{u}}\\n")
                    return 0

                def close(self):
                    pass
        """),
        encoding="utf-8",
    )
    return str(tmp_path)


def test_worker_reuses_same_process_and_ydl_instance(tmp_path):
    src = _make_fake_ytdlp_pkg(tmp_path, version="2026.1")
    pool = worker_pool.WorkerPool(max_workers=2)
    try:
        r1 = pool.run(["--no-warnings", "track-a"], src, timeout=5)
        r2 = pool.run(["--no-warnings", "track-b"], src, timeout=5)
        assert r1.returncode == 0 and r2.returncode == 0
        pid1, call1, ver1, u1 = r1.stdout.strip().split(":")
        pid2, call2, ver2, u2 = r2.stdout.strip().split(":")
        assert pid1 == pid2, "second call should reuse the same persistent worker process"
        assert int(call1) == 1 and int(call2) == 2
        assert ver1 == ver2 == "2026.1"
        assert (u1, u2) == ("track-a", "track-b")
    finally:
        pool.close()


def test_worker_timeout_kills_and_next_call_respawns(tmp_path):
    src = _make_fake_ytdlp_pkg(tmp_path, version="2026.1", sleep_on_url=5.0)
    pool = worker_pool.WorkerPool(max_workers=1)
    try:
        r1 = pool.run(["ok1"], src, timeout=5)
        pid1 = r1.stdout.strip().split(":")[0]
        with pytest.raises(subprocess.TimeoutExpired):
            pool.run(["sleep"], src, timeout=0.3)
        r2 = pool.run(["ok2"], src, timeout=5)
        assert r2.returncode == 0
        pid2, call2, _, u2 = r2.stdout.strip().split(":")
        assert pid2 != pid1, "timed-out worker must be killed and replaced by a fresh process"
        assert int(call2) == 1 and u2 == "ok2"
    finally:
        pool.close()


def test_recycle_replaces_idle_workers(tmp_path):
    src = _make_fake_ytdlp_pkg(tmp_path, version="2026.1")
    pool = worker_pool.WorkerPool(max_workers=1)
    try:
        pid1 = pool.run(["a"], src, timeout=5).stdout.strip().split(":")[0]
        pool.recycle()
        pid2 = pool.run(["b"], src, timeout=5).stdout.strip().split(":")[0]
        assert pid2 != pid1
    finally:
        pool.close()


def test_download_error_returns_nonzero_without_killing_worker(tmp_path):
    src = _make_fake_ytdlp_pkg(tmp_path, version="2026.1")
    pool = worker_pool.WorkerPool(max_workers=1)
    try:
        r1 = pool.run(["ok"], src, timeout=5)
        pid1 = r1.stdout.strip().split(":")[0]
        r_err = pool.run(["fail"], src, timeout=5)
        assert r_err.returncode == 1
        assert "unavailable" in r_err.stderr
        r2 = pool.run(["ok2"], src, timeout=5)
        pid2 = r2.stdout.strip().split(":")[0]
        assert pid2 == pid1 and r2.returncode == 0
    finally:
        pool.close()


def test_non_ytdlp_binary_raises_worker_unavailable(tmp_path):
    fake = tmp_path / "fake-ytdlp"
    fake.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
    pool = worker_pool.WorkerPool(max_workers=1)
    try:
        with pytest.raises(worker_pool.WorkerUnavailable):
            pool.run(["--print", "%(id)s", "x"], str(fake), timeout=5)
    finally:
        pool.close()


def test_with_system_config_prepends_existing_conf_unless_overridden(tmp_path):
    conf = tmp_path / "yt-dlp.conf"
    conf.write_text("--cookies /etc/yt-dlp/cookies.txt\n", encoding="utf-8")
    assert worker_pool._with_system_config(["-f", "140", "url"], str(conf)) == [
        "--config-locations",
        str(conf),
        "-f",
        "140",
        "url",
    ]
    assert worker_pool._with_system_config(["--ignore-config", "url"], str(conf)) == [
        "--ignore-config",
        "url",
    ]
    assert worker_pool._with_system_config(["url"], str(tmp_path / "missing.conf")) == ["url"]
