"""
The agent loop: claim a job, crawl it, extract, send, finish.

Agent       claims jobs up to CAPACITY and runs each as a JobRun. On SIGTERM it
            stops claiming, gives running jobs SHUTDOWN_GRACE_SECONDS to finish,
            then hands the rest back (POST .../release, which doesn't use up an
            attempt).
JobRun      one job: Scrapy in a spawned child (app/crawler/runner.py) streams
            files back; each is extracted here, uploaded if the crawl keeps files,
            and its result queued in the spool, which a sender drains in batches.
            Heartbeats renew the lease and carry progress; "cancel" stops the crawl
            and drops what's unsent, "drain" stops new claims.

A job that moves to another agent starts again from the top; the server's receipts
stop repeats being saved twice. Scrapy's JOBDIR isn't used: it wouldn't move with
the job.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import multiprocessing
import os
import queue as _queue
import shutil
import signal
import time
from pathlib import Path

from app.agent.client import (AgentClient, AuthError, LeaseLost, Rejected, Unavailable, backoff)
from app.agent.settings import AgentSettings
from app.agent.spool import Spool

logger = logging.getLogger("metaminer.agent")

# A start URL that failed like this won't work on another try (mirrors the server's list).
PERMANENT_START_ERRORS = (
    "DNS lookup failed", "CannotResolveHost", "Connection was refused", "ConnectionRefused",
    "No route to host", "is an internal address", "is an internal name",
)
FLUSH_SECONDS = 2.0        # longest a result waits before it's spooled
MAX_LOG_BUFFER = 2000      # forwarded log lines kept while the API is unreachable
LOG_BATCH = 500


# ── The Scrapy child ──────────────────────────────────────────────────────────

class _QueueLogHandler(logging.Handler):
    """Send WARNING and above from the crawl back to the agent, for the task's log."""

    def __init__(self, q):
        super().__init__(level=logging.WARNING)
        self.q = q

    def emit(self, record):
        try:
            self.q.put({"type": "log", "level": record.levelname if record.levelname in
                        ("DEBUG", "INFO", "WARNING", "ERROR") else "ERROR",
                        "logger": record.name[:128], "message": self.format(record)[:8000]})
        except Exception:  # noqa: BLE001 - logging must never break the crawl
            pass


def _crawl_child(url: str, values: dict, options: dict, output_dir: str, result_queue) -> None:
    """Runs in a spawned process."""
    try:
        logging.getLogger().addHandler(_QueueLogHandler(result_queue))
        from app.crawler.runner import run_crawl
        run_crawl(
            url, values, result_queue, output_dir=output_dir,
            allowed_file_types=options.get("allowed_file_types"),
            depth_limit=options.get("depth_limit"),
            full_download=bool(options.get("full_download")),
            robotstxt_obey=options.get("robotstxt_obey"),
            crawl_images=options.get("crawl_images"),
            allow_cross_domain=options.get("allow_cross_domain"),
        )
    except Exception as e:  # noqa: BLE001 - reported to the parent
        result_queue.put({"error": f"{type(e).__name__}: {e}"})


async def _file_chunks(path: Path, size: int = 1024 * 1024):
    with open(path, "rb") as f:
        while chunk := await asyncio.to_thread(f.read, size):
            yield chunk


# ── One job ───────────────────────────────────────────────────────────────────

class JobRun:
    def __init__(self, agent: "Agent", job: dict):
        self.agent, self.job = agent, job
        self.api: AgentClient = agent.api
        self.spool: Spool = agent.spool
        self.ident = {"job_id": job["job_id"], "lease_id": job["lease_id"]}
        self.options = job.get("options") or {}
        self.values = job.get("settings") or {}
        self.files_seen = 0
        self.done: dict | None = None
        self.error: str | None = None
        self.stop_reason: str | None = None     # cancelled | lost | handback
        self.pending: list[dict] = []
        self.logs: list[dict] = []
        self._pending_since = 0.0
        self._send_failures = 0
        self._next_send = 0.0
        self._paused = False
        self._proc = None
        self._stopped = asyncio.Event()

    @property
    def job_id(self) -> int:
        return self.job["job_id"]

    def stop(self, reason: str) -> None:
        if self.stop_reason is None:
            self.stop_reason = reason
            logger.info("Stopping job | job_id=%d | reason=%s", self.job_id, reason)
        self._stopped.set()

    def log(self, level: str, message: str) -> None:
        getattr(logger, level.lower())("%s | job_id=%d", message, self.job_id)
        self._keep_log({"level": level, "logger": "agent", "message": message[:8000]})

    def _keep_log(self, entry: dict) -> None:
        self.logs.append(entry)
        del self.logs[:-MAX_LOG_BUFFER]

    async def run(self) -> None:
        out = self.agent.settings.work_dir / f"job_{self.job_id}"
        out.mkdir(parents=True, exist_ok=True)
        ctx = multiprocessing.get_context("spawn")
        q = ctx.Queue()
        self._proc = ctx.Process(target=_crawl_child, daemon=True,
                                 args=(self.job["url"], self.values, self.options, str(out), q))
        logger.info("Starting job | job_id=%d | attempt=%d | url=%s",
                    self.job_id, self.job.get("attempt", 1), self.job["url"])
        self._proc.start()
        beats = asyncio.create_task(self._heartbeats())
        try:
            await self._crawl(q)
            await self._finish()
        finally:
            beats.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await beats
            self._kill_child()
            shutil.rmtree(out, ignore_errors=True)

    # --- crawling ---

    async def _crawl(self, q) -> None:
        while self.stop_reason is None:
            self._pause_if_full()
            got = await self._drain(q)
            await self._flush(force=time.monotonic() - self._pending_since > FLUSH_SECONDS)
            await self._send_spooled()
            await self._send_logs()
            if not self._proc.is_alive():
                await self._drain(q)          # anything sent just before it exited
                if self.done is None and self.error is None:
                    self.error = f"The crawler exited unexpectedly (exit code {self._proc.exitcode})"
                return
            if not got:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._stopped.wait(), 0.5)

    async def _drain(self, q) -> bool:
        got = False
        while self.stop_reason is None:
            try:
                msg = q.get_nowait()
            except _queue.Empty:
                break
            except (EOFError, OSError):
                break
            got = True
            kind = msg.get("type")
            if kind == "file":
                await self._file(msg)
            elif kind == "done":
                self.done = msg
            elif kind == "log":
                self._keep_log({k: msg[k] for k in ("level", "logger", "message")})
            elif "error" in msg:
                self.error = msg["error"]
        return got

    def _pause_if_full(self) -> None:
        """Stop Scrapy while the spool is full (SIGSTOP), and carry on once it has room."""
        if not hasattr(signal, "SIGSTOP") or not self._proc.is_alive():
            return
        if not self._paused and self.spool.full():
            os.kill(self._proc.pid, signal.SIGSTOP)
            self._paused = True
            self.log("WARNING", f"Result spool full ({self.spool.size // (1024 * 1024)} MB); "
                                "crawl paused until results can be sent")
        elif self._paused and self.spool.size < self.spool.max_bytes * 0.9:
            os.kill(self._proc.pid, signal.SIGCONT)
            self._paused = False
            self.log("INFO", "Crawl resumed")

    def _kill_child(self) -> None:
        proc = self._proc
        if proc is None or not proc.is_alive():
            return
        if self._paused and hasattr(signal, "SIGCONT"):
            with contextlib.suppress(OSError):
                os.kill(proc.pid, signal.SIGCONT)
        proc.terminate()
        proc.join(timeout=10)
        if proc.is_alive():
            proc.kill()
            proc.join(timeout=5)

    async def _file(self, msg: dict) -> None:
        from app.extraction import extract_file

        self.files_seen += 1
        path = Path(msg["path"])
        item = {"source_url": msg["source_url"], "etag": msg.get("etag"),
                "last_modified": msg.get("last_modified")}
        try:
            result = await asyncio.to_thread(extract_file, path, self.values.get("PDF_MODE_ENABLED"))
            item["result"] = result.model_dump(mode="json")
            if self.options.get("retain_files"):
                upload_id = await self._upload(path, result)
                if upload_id:
                    item["upload_id"] = upload_id
        except LeaseLost:
            self.stop("lost")
            return
        except Exception as e:  # noqa: BLE001 - one bad file mustn't stop the crawl
            item.pop("result", None)
            item["error"] = f"{type(e).__name__}: {e}"[:2000]
            logger.warning("Extraction failed | job_id=%d | url=%s | %s",
                           self.job_id, msg["source_url"], item["error"])
        finally:
            with contextlib.suppress(OSError):
                path.unlink()
        if not self.pending:
            self._pending_since = time.monotonic()
        self.pending.append(item)
        if len(self.pending) >= self.agent.settings.BATCH_SIZE:
            await self._flush(force=True)

    async def _upload(self, path: Path, result) -> str | None:
        size = path.stat().st_size
        try:
            target = await self.api.upload_url(self.ident, sha256=result.sha256,
                                               file_name=result.file_name, size=size)
            await self.api.put_upload(self.ident, target, _file_chunks(path), size)
            return target["upload_id"]
        except LeaseLost:
            raise
        except Exception as e:  # noqa: BLE001 - the metadata still counts without the file
            self.log("WARNING", f"Couldn't upload {result.file_name}; its metadata is saved "
                                f"without the file | {type(e).__name__}: {e}")
            return None

    # --- sending ---

    async def _flush(self, force: bool = False) -> None:
        if self.pending and (force or len(self.pending) >= self.agent.settings.BATCH_SIZE):
            self.spool.add(self.ident, self.pending)
            self.pending = []

    async def _send_spooled(self, retry_for: float = 0.0) -> bool:
        """Send this job's spooled batches. True once none are left."""
        if time.monotonic() < self._next_send and not retry_for:
            return False
        for batch in self.spool.batches(self.job_id):
            try:
                await self.api.results(batch.job, batch.results, retry_for=retry_for)
            except LeaseLost:
                self.stop("lost")
                return False
            except Rejected as e:
                self.log("ERROR", f"The server refused a batch of {len(batch.results)} result(s); "
                                  f"dropped | {e}")
            except Unavailable as e:
                self._send_failures += 1
                wait = backoff(self._send_failures)
                self._next_send = time.monotonic() + wait
                logger.warning("Couldn't send results; trying again in %.0fs | job_id=%d | %s",
                               wait, self.job_id, e)
                return False
            self._send_failures = 0
            self.spool.remove(batch.path)
        return True

    async def _send_logs(self) -> None:
        while self.logs and self.stop_reason in (None, "handback"):
            batch, self.logs = self.logs[:LOG_BATCH], self.logs[LOG_BATCH:]
            try:
                await self.api.logs(self.ident, batch)
            except LeaseLost:
                self.stop("lost")
                return
            except (Unavailable, Rejected):
                self.logs[:0] = batch[-MAX_LOG_BUFFER:]
                return

    async def _heartbeats(self) -> None:
        interval = float(self.job.get("heartbeat_seconds", 20))
        lease = float(self.job.get("lease_seconds", 90))
        while True:
            await asyncio.sleep(interval)
            try:
                action = await self.api.heartbeat(self.ident, retry_for=max(lease - interval - 5, 5),
                                                  files_seen=self.files_seen)
            except LeaseLost:
                self.stop("lost")
                return
            except (Unavailable, Rejected) as e:
                logger.warning("Heartbeat failed | job_id=%d | %s", self.job_id, e)
                continue
            if action == "cancel":
                self.stop("cancelled")
                return
            if action == "drain":
                self.agent.draining = True

    # --- finishing ---

    async def _finish(self) -> None:
        reason = self.stop_reason
        if reason in ("cancelled", "lost"):
            self._kill_child()
            if reason == "lost":
                # A 409 on results can mean the crawl was cancelled; a heartbeat
                # lets the server record that now instead of when the lease runs out.
                with contextlib.suppress(Exception):
                    if await self.api.heartbeat(self.ident, retry_for=0) == "cancel":
                        reason = "cancelled"
            dropped = self.spool.drop_job(self.job_id)
            logger.info("Job dropped | job_id=%d | reason=%s | unsent batches dropped=%d",
                        self.job_id, reason, dropped)
            return
        await self._flush(force=True)
        if reason == "handback":
            self._kill_child()
            await self._send_spooled(retry_for=10)
            await self._send_logs()
            self.spool.drop_job(self.job_id)
            with contextlib.suppress(Exception):
                status = await self.api.release(self.ident)
                logger.info("Job handed back | job_id=%d | status=%s", self.job_id, status)
            return

        # Finished crawling: everything must be sent before the job is reported done.
        while not await self._send_spooled(retry_for=300):
            if self.stop_reason in ("cancelled", "lost"):
                await self._finish()
                return
            await asyncio.sleep(backoff(self._send_failures))
        await self._send_logs()

        done = self.done or {}
        failed = [{"url": str(f.get("url", ""))[:4096], "error": str(f.get("error", ""))[:2000]}
                  for f in done.get("failed_urls", [])[:200]]
        progress = {"files_seen": self.files_seen, "failure_count": done.get("failure_count", 0),
                    "failed_urls": failed}
        try:
            if self.error or not done.get("start_url_succeeded", False):
                reason_text = self.error or "; ".join(f"{f['url']}: {f['error']}" for f in failed) \
                    or f"The start URL never answered (closed_reason={done.get('closed_reason')})"
                retryable = not any(s in reason_text for s in PERMANENT_START_ERRORS)
                status = await self.api.fail(self.ident, error=f"Start URL failed: {reason_text}"[:4000],
                                             retryable=retryable, **progress)
            else:
                status = await self.api.complete(self.ident, **progress)
            logger.info("Job finished | job_id=%d | status=%s | files=%d",
                        self.job_id, status, self.files_seen)
        except LeaseLost:
            logger.warning("Job was taken back before it finished | job_id=%d", self.job_id)
        self.spool.drop_job(self.job_id)


# ── The agent ─────────────────────────────────────────────────────────────────

def load_token(settings: AgentSettings) -> str | None:
    if settings.TOKEN:
        return settings.TOKEN.strip()
    if settings.token_file.is_file():
        return settings.token_file.read_text(encoding="utf-8").strip() or None
    return None


def save_token(settings: AgentSettings, token: str) -> None:
    settings.STATE_DIR.mkdir(parents=True, exist_ok=True)
    fd = os.open(settings.token_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(token)


class Agent:
    def __init__(self, settings: AgentSettings, api: AgentClient | None = None):
        self.settings = settings
        self.api = api or AgentClient(settings.API_URL, timeout=settings.REQUEST_TIMEOUT_SECONDS)
        self.spool = Spool(settings.spool_dir, settings.SPOOL_MAX_MB * 1024 * 1024)
        self.runs: dict[int, tuple[JobRun, asyncio.Task]] = {}
        self.draining = False
        self.stopping = asyncio.Event()

    async def ensure_token(self) -> None:
        token = load_token(self.settings)
        if token is None:
            if not self.settings.ENROLMENT_TOKEN:
                raise AuthError("No agent token: set METAMINER_ENROLMENT_TOKEN for the first start "
                                "(from `python -m app.cli agent enrol` on the server)")
            reply = await self.api.register(self.settings.ENROLMENT_TOKEN.strip(), self.settings.CAPACITY)
            token = reply["token"]
            save_token(self.settings, token)
            logger.info("Registered as agent %r; token saved to %s", reply["name"], self.settings.token_file)
        self.api.token = token

    def request_stop(self) -> None:
        if not self.stopping.is_set():
            logger.info("Shutting down: no new jobs; running ones get %.0fs to finish",
                        self.settings.SHUTDOWN_GRACE_SECONDS)
            self.stopping.set()

    async def run(self) -> None:
        from app.extraction.settings import ExtractionSettings, use_settings
        use_settings(ExtractionSettings(TEMP_DIR=self.settings.work_dir / "extract"))
        self.settings.work_dir.mkdir(parents=True, exist_ok=True)
        await self.ensure_token()
        logger.info("Agent running | api=%s | capacity=%d", self.settings.API_URL, self.settings.CAPACITY)
        try:
            await self._loop()
        finally:
            await self._shutdown()

    async def _loop(self) -> None:
        while not self.stopping.is_set():
            self._reap()
            await self._send_orphans()
            started = False
            if len(self.runs) < self.settings.CAPACITY and not (self.draining and self.runs):
                try:
                    reply = await self.api.claim()
                except (Unavailable, Rejected) as e:
                    logger.warning("Couldn't ask for work | %s", e)
                else:
                    drain = bool(reply) and reply.get("action") == "drain"
                    if drain and not self.draining:
                        logger.info("Draining: finishing current jobs, taking no new ones")
                    self.draining = drain
                    if reply and reply.get("action") == "run":
                        job = reply["job"]
                        run = JobRun(self, job)
                        self.runs[job["job_id"]] = (run, asyncio.create_task(run.run()))
                        started = True
            if started:
                continue   # room for more? ask again straight away
            await self._wait(self.settings.POLL_SECONDS)

    async def _wait(self, seconds: float) -> None:
        tasks = [t for _, t in self.runs.values()]
        stop = asyncio.create_task(self.stopping.wait())
        try:
            await asyncio.wait([stop, *tasks], timeout=seconds, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stop.cancel()

    def _reap(self) -> None:
        for job_id, (run, task) in list(self.runs.items()):
            if task.done():
                del self.runs[job_id]
                if not task.cancelled() and task.exception():
                    exc = task.exception()
                    if isinstance(exc, AuthError):
                        raise exc
                    logger.error("Job crashed | job_id=%d | %r", job_id, exc)

    async def _send_orphans(self) -> None:
        """Batches left by jobs this process isn't running (e.g. from before a restart)."""
        for batch in self.spool.batches():
            if batch.job["job_id"] in self.runs:
                continue
            try:
                await self.api.results(batch.job, batch.results)
            except Unavailable:
                return
            except (LeaseLost, Rejected):
                pass   # the job's next agent will crawl these files again
            self.spool.remove(batch.path)

    async def _shutdown(self) -> None:
        if self.runs:
            tasks = [t for _, t in self.runs.values()]
            _, still = await asyncio.wait(tasks, timeout=self.settings.SHUTDOWN_GRACE_SECONDS)
            for run, task in list(self.runs.values()):
                if task in still:
                    run.stop("handback")
            if still:
                await asyncio.wait(still, timeout=60)
            self._reap_quietly()
        await self.api.aclose()

    def _reap_quietly(self) -> None:
        with contextlib.suppress(Exception):
            self._reap()


async def main(settings: AgentSettings) -> int:
    agent = Agent(settings)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError, AttributeError):
            loop.add_signal_handler(sig, agent.request_stop)
    try:
        await agent.run()
    except AuthError as e:
        logger.error("Stopping: %s", e)
        return 3
    return 0
