"""
The agent's side of /agent/v1.

Errors come back as:
  LeaseLost   409: the job is no longer this agent's; drop it.
  AuthError   401: the token was revoked or is wrong; the agent stops.
  Rejected    another 4xx: retrying won't help.
  Unavailable the server couldn't be reached, or kept failing (5xx, 429), for the
              whole retry window the caller allowed.
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Any, AsyncIterator

import httpx

from app.agent import VERSION

logger = logging.getLogger("metaminer.agent.client")

API = "/agent/v1"


class AgentAPIError(Exception):
    pass


class LeaseLost(AgentAPIError):
    pass


class AuthError(AgentAPIError):
    pass


class Rejected(AgentAPIError):
    def __init__(self, status: int, detail: str):
        super().__init__(f"{status}: {detail}")
        self.status = status


class Unavailable(AgentAPIError):
    pass


def backoff(attempt: int, cap: float = 60.0) -> float:
    """Seconds to wait before retry number `attempt` (1, 2, ...): exponential, with jitter."""
    return min(cap, 2 ** (attempt - 1)) * random.uniform(0.5, 1.0)


def _detail(resp: httpx.Response) -> str:
    try:
        detail = resp.json().get("detail")
    except Exception:  # noqa: BLE001 - any non-JSON body
        detail = None
    return str(detail if detail is not None else resp.text[:200])


class AgentClient:
    def __init__(self, base_url: str, token: str = "", *, timeout: float = 60.0,
                 transport: httpx.AsyncBaseTransport | None = None):
        self.base_url = base_url.rstrip("/")
        self.token = token
        self._http = httpx.AsyncClient(base_url=self.base_url, timeout=timeout, transport=transport,
                                       headers={"User-Agent": f"metaminer-agent/{VERSION}"})

    async def aclose(self) -> None:
        await self._http.aclose()

    def _auth(self, token: str | None = None) -> dict:
        return {"Authorization": f"Bearer {token or self.token}"}

    async def _request(self, method: str, path: str, *, retry_for: float = 0.0,
                       token: str | None = None, **kwargs) -> httpx.Response:
        """Send, retrying network errors, 5xx and 429 with backoff for up to retry_for seconds."""
        deadline = time.monotonic() + retry_for
        attempt = 0
        while True:
            attempt += 1
            try:
                resp = await self._http.request(method, path, headers=self._auth(token), **kwargs)
            except httpx.TransportError as e:
                problem = f"{type(e).__name__}: {e}"
            else:
                if resp.status_code < 400:
                    return resp
                if resp.status_code == 409:
                    raise LeaseLost(_detail(resp))
                if resp.status_code == 401:
                    raise AuthError(_detail(resp))
                if resp.status_code < 500 and resp.status_code != 429:
                    raise Rejected(resp.status_code, _detail(resp))
                problem = f"HTTP {resp.status_code}: {_detail(resp)}"
            wait = backoff(attempt)
            if time.monotonic() + wait > deadline:
                raise Unavailable(f"{method} {path}: {problem}")
            logger.warning("API call failed, retrying in %.0fs | %s %s | %s", wait, method, path, problem)
            await asyncio.sleep(wait)

    # ── Calls ────────────────────────────────────────────────────────────────

    async def register(self, enrolment_token: str, capacity: int) -> dict:
        resp = await self._request("POST", f"{API}/register", token=enrolment_token, retry_for=300,
                                   json={"version": VERSION, "capacity": capacity})
        return resp.json()

    async def claim(self) -> dict | None:
        """{"action": "run", "job": {...}}, {"action": "drain"}, or None when there's no work."""
        resp = await self._request("POST", f"{API}/jobs/claim", retry_for=30)
        return None if resp.status_code == 204 else resp.json()

    async def _job(self, job: dict, what: str, retry_for: float, **body) -> dict | None:
        resp = await self._request("POST", f"{API}/jobs/{job['job_id']}/{what}", retry_for=retry_for,
                                   json={"lease_id": job["lease_id"], **body})
        return resp.json() if resp.content else None

    async def heartbeat(self, job: dict, *, retry_for: float, **progress) -> str:
        return (await self._job(job, "heartbeat", retry_for, **progress))["action"]

    async def results(self, job: dict, results: list[dict], *, retry_for: float = 0.0) -> list[dict]:
        return (await self._job(job, "results", retry_for, results=results))["receipts"]

    async def logs(self, job: dict, entries: list[dict]) -> None:
        await self._job(job, "logs", 10, entries=entries)

    async def upload_url(self, job: dict, *, sha256: str, file_name: str, size: int) -> dict:
        return await self._job(job, "upload-url", 60, sha256=sha256, file_name=file_name, size=size)

    async def put_upload(self, job: dict, target: dict, chunks: AsyncIterator[bytes], size: int) -> None:
        """PUT the file where upload-url said: to the API (a path), or to S3 (a full URL)."""
        url = target["url"]
        headers = {**target.get("headers", {}), "Content-Length": str(size)}
        if url.startswith("/"):
            resp = await self._http.put(url, params={"lease_id": job["lease_id"]},
                                        headers={**headers, **self._auth()}, content=chunks)
        else:   # presigned: the URL is the credential, so no agent token goes to the bucket
            async with httpx.AsyncClient(timeout=self._http.timeout) as bucket:
                resp = await bucket.put(url, headers=headers, content=chunks)
        if resp.status_code == 409:
            raise LeaseLost(_detail(resp))
        if resp.status_code >= 400:
            raise Rejected(resp.status_code, _detail(resp))

    async def complete(self, job: dict, **body) -> str:
        return (await self._job(job, "complete", 300, **body))["status"]

    async def fail(self, job: dict, **body) -> str:
        return (await self._job(job, "fail", 300, **body))["status"]

    async def release(self, job: dict) -> str:
        return (await self._job(job, "release", 20))["status"]

    async def __aenter__(self) -> "AgentClient":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()
