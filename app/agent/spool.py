"""
Results waiting to be sent, kept on disk so an API outage or a restart loses nothing.

One file per batch, under <spool>/<job_id>/<seq>.json, holding the job's lease and
the results. Files are written whole (temp file, then rename), so a crash never
leaves half a batch. Batches are sent oldest first; a sent batch is deleted. A
batch whose lease is gone is dropped: the server refuses it, and the job's next
agent crawls those files again.

The spool is capped at max_bytes. full() tells the crawl to pause, rather than
dropping results.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger("metaminer.agent.spool")


@dataclass(frozen=True)
class Batch:
    path: Path
    job: dict          # {"job_id", "lease_id"}
    results: list[dict]


class Spool:
    def __init__(self, root: Path, max_bytes: int):
        self.root = Path(root)
        self.max_bytes = max_bytes
        self.root.mkdir(parents=True, exist_ok=True)
        self._bytes = sum(p.stat().st_size for p in self.root.rglob("*.json"))
        self._seq = max((int(p.stem) for p in self.root.rglob("*.json") if p.stem.isdigit()), default=0)

    @property
    def size(self) -> int:
        return self._bytes

    def full(self) -> bool:
        return self._bytes >= self.max_bytes

    def add(self, job: dict, results: list[dict]) -> Path:
        self._seq += 1
        folder = self.root / str(int(job["job_id"]))
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{self._seq:010d}.json"
        tmp = path.with_suffix(".tmp")
        data = json.dumps({"job_id": job["job_id"], "lease_id": job["lease_id"],
                           "results": results}).encode("utf-8")
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        self._bytes += len(data)
        return path

    def batches(self, job_id: int | None = None) -> list[Batch]:
        """Waiting batches, oldest first: for one job, or all of them."""
        folders = [self.root / str(job_id)] if job_id is not None else \
            sorted((p for p in self.root.iterdir() if p.is_dir()), key=lambda p: p.name)
        out = []
        for folder in folders:
            for path in sorted(folder.glob("*.json")) if folder.is_dir() else ():
                try:
                    data = json.loads(path.read_text(encoding="utf-8"))
                    out.append(Batch(path, {"job_id": data["job_id"], "lease_id": data["lease_id"]},
                                     data["results"]))
                except (OSError, ValueError, KeyError) as e:
                    logger.error("Unreadable spool file, removing it | file=%s | %s", path, e)
                    self.remove(path)
        return sorted(out, key=lambda b: b.path.name)

    def remove(self, path: Path) -> None:
        try:
            size = path.stat().st_size
            path.unlink()
        except FileNotFoundError:
            return
        self._bytes = max(0, self._bytes - size)

    def drop_job(self, job_id: int) -> int:
        """Forget a job's unsent batches. Returns how many there were."""
        batches = self.batches(job_id)
        for b in batches:
            self.remove(b.path)
        shutil.rmtree(self.root / str(job_id), ignore_errors=True)
        return len(batches)

    def pending(self, job_id: int) -> int:
        folder = self.root / str(job_id)
        return len(list(folder.glob("*.json"))) if folder.is_dir() else 0
