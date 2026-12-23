"""
exiftool access for metadata extraction.

Starting exiftool costs tens of milliseconds per run (Perl start-up), far more than
reading one file's metadata. So each process keeps one long-running exiftool in
`-stay_open` mode and sends it one command at a time:

  - one command runs at a time per process (a lock), since the crawl worker calls
    in from several threads;
  - each command has a timeout (EXIFTOOL_TIMEOUT_SECONDS). On timeout, or if
    exiftool dies, the process is killed and a fresh one starts on the next call;
  - after a fork (Celery prefork workers) the child starts its own exiftool rather
    than sharing the parent's pipes;
  - it shuts down cleanly when the Python process exits.
"""
from __future__ import annotations

import atexit
import json
import logging
import os
import re
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from tenacity import retry, stop_after_attempt, wait_fixed, retry_if_exception_type
from app.extraction.settings import get_settings

logger = logging.getLogger("metaminer.exiftool")


class ExiftoolError(RuntimeError):
    pass


@dataclass
class ExiftoolResult:
    returncode: int
    stdout: str
    stderr: str


class _StreamReader:
    """Collects a pipe's output on a background thread so reads can time out."""

    def __init__(self, stream):
        self._stream = stream
        self._buf = bytearray()
        self._cond = threading.Condition()
        self._eof = False
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        try:
            while chunk := self._stream.read(65536):
                with self._cond:
                    self._buf += chunk
                    self._cond.notify_all()
        except (OSError, ValueError):
            pass
        finally:
            with self._cond:
                self._eof = True
                self._cond.notify_all()

    def read_until(self, pattern: re.Pattern[bytes], deadline: float) -> tuple[bytes, tuple]:
        """Return (output before the match, the match's groups) and consume both.

        Raises TimeoutError at the deadline, EOFError if the pipe closes first.
        """
        with self._cond:
            while True:
                match = pattern.search(self._buf)
                if match:
                    # Copy out before trimming: a match on a bytearray reads
                    # its groups from the live buffer.
                    before = bytes(self._buf[: match.start()])
                    groups = tuple(bytes(g) for g in match.groups())
                    del self._buf[: match.end()]
                    return before, groups
                if self._eof:
                    raise EOFError
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError
                self._cond.wait(remaining)


class StayOpenExiftool:
    """One long-running `exiftool -stay_open` process, shared within a process."""

    def __init__(self, command: list[str] | None = None, timeout: float | None = None):
        self._command = command
        self._timeout = timeout
        self._lock = threading.Lock()
        self._proc: subprocess.Popen | None = None
        self._stdout: _StreamReader | None = None
        self._stderr: _StreamReader | None = None
        self._owner_pid: int | None = None
        self._seq = 0

    # -- lifecycle ----------------------------------------------------------

    @property
    def pid(self) -> int | None:
        return self._proc.pid if self._proc else None

    def _start(self):
        command = self._command or [get_settings().EXIFTOOL_PATH]
        try:
            self._proc = subprocess.Popen(
                [*command, "-stay_open", "True", "-@", "-"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                bufsize=0,
            )
        except FileNotFoundError:
            raise ExiftoolError(
                f"exiftool not found at '{command[0]}'. Ensure it is installed and on PATH."
            ) from None
        self._stdout = _StreamReader(self._proc.stdout)
        self._stderr = _StreamReader(self._proc.stderr)
        self._owner_pid = os.getpid()
        logger.debug("Started exiftool -stay_open | pid=%d", self._proc.pid)

    def _kill(self):
        proc, self._proc = self._proc, None
        self._stdout = self._stderr = None
        if proc is None:
            return
        try:
            proc.kill()
            proc.wait(timeout=5)
        except Exception:
            pass

    def close(self):
        """Ask exiftool to exit, killing it if it doesn't."""
        with self._lock:
            proc = self._proc
            if proc is None or self._owner_pid != os.getpid():
                return
            try:
                proc.stdin.write(b"-stay_open\nFalse\n")
                proc.stdin.flush()
                proc.wait(timeout=2)
                self._proc = None
            except Exception:
                pass
            self._kill()

    def _reset_after_fork(self):
        # The child must not use (or kill) the parent's exiftool.
        self._lock = threading.Lock()
        self._proc = None
        self._stdout = self._stderr = None
        self._owner_pid = None

    # -- commands -----------------------------------------------------------

    def run(self, args: list[str]) -> ExiftoolResult:
        """Run one exiftool command, like `exiftool *args`, in the shared process."""
        for arg in args:
            if "\n" in arg or "\r" in arg:
                raise ExiftoolError(f"exiftool argument contains a newline: {arg!r}")
        timeout = self._timeout or get_settings().EXIFTOOL_TIMEOUT_SECONDS
        with self._lock:
            if self._owner_pid != os.getpid():
                self._reset_after_fork()
            if self._proc is None or self._proc.poll() is not None:
                if self._proc is not None:
                    logger.warning("exiftool process died; restarting | exit=%s",
                                   self._proc.returncode)
                    self._kill()
                self._start()

            self._seq += 1
            seq = self._seq
            stdout_done = re.compile(rb"\{ready%d\}\r?\n" % seq)
            stderr_done = re.compile(rb"\{ready%d status=(-?\d+)\}\r?\n" % seq)
            lines = [
                "-charset", "filename=utf8",
                *args,
                "-echo4", f"{{ready{seq} status=${{status}}}}",
                f"-execute{seq}",
            ]
            payload = ("\n".join(lines) + "\n").encode("utf-8")
            deadline = time.monotonic() + timeout
            try:
                self._proc.stdin.write(payload)
                self._proc.stdin.flush()
                stderr, status = self._stderr.read_until(stderr_done, deadline)
                stdout, _ = self._stdout.read_until(stdout_done, deadline)
            except TimeoutError:
                logger.warning("exiftool timed out after %ss; restarting | args=%s",
                               timeout, args)
                self._kill()
                raise ExiftoolError(f"exiftool timed out on {args[-1] if args else ''}") from None
            except (EOFError, BrokenPipeError, OSError) as e:
                self._kill()
                raise ExiftoolError(f"exiftool exited unexpectedly: {e!r}") from None

        return ExiftoolResult(
            returncode=int(status[0]),
            stdout=stdout.decode("utf-8", errors="replace"),
            stderr=stderr.decode("utf-8", errors="replace"),
        )


_exiftool = StayOpenExiftool()
if hasattr(os, "register_at_fork"):  # POSIX only
    os.register_at_fork(after_in_child=_exiftool._reset_after_fork)
atexit.register(_exiftool.close)


def run_exiftool(args: list[str]) -> ExiftoolResult:
    """Run `exiftool *args` in this process's shared exiftool."""
    return _exiftool.run(args)


@retry(
    retry=retry_if_exception_type(ExiftoolError),
    stop=stop_after_attempt(3),
    wait=wait_fixed(1),
    reraise=True,
)
def extract_metadata(file_path: str | Path) -> dict:
    """Run exiftool on a file and return parsed JSON metadata (first element)."""
    path = str(file_path)
    result = run_exiftool(["-json", "-a", "-u", "-g", path])

    if result.returncode != 0:
        raise ExiftoolError(f"exiftool exited {result.returncode}: {result.stderr.strip()}")

    try:
        data = json.loads(result.stdout)
        return data[0] if data else {}
    except (json.JSONDecodeError, IndexError) as e:
        raise ExiftoolError(f"Failed to parse exiftool output: {e}")


_version: str | None = None


def get_exiftool_version() -> str | None:
    """exiftool's version, looked up once per process (failures are not cached)."""
    global _version
    if _version is not None:
        return _version
    try:
        result = subprocess.run(
            [get_settings().EXIFTOOL_PATH, "-ver"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if result.returncode == 0 and result.stdout.strip():
            _version = result.stdout.strip()
        return _version
    except Exception:
        return None
