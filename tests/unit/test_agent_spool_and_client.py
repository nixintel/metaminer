"""The agent's result spool and its API client's error handling."""
import httpx
import pytest

from app.agent import client as client_mod
from app.agent.client import AgentClient, AuthError, LeaseLost, Rejected, Unavailable, backoff
from app.agent.spool import Spool

pytestmark = pytest.mark.unit

JOB = {"job_id": 7, "lease_id": "abc"}


def test_spool_keeps_batches_in_order_across_a_restart(tmp_path):
    spool = Spool(tmp_path, max_bytes=10_000)
    spool.add(JOB, [{"n": 1}])
    spool.add({"job_id": 8, "lease_id": "x"}, [{"n": 2}])
    spool.add(JOB, [{"n": 3}])

    again = Spool(tmp_path, max_bytes=10_000)      # a new process
    assert [b.results[0]["n"] for b in again.batches()] == [1, 2, 3]
    assert [b.results[0]["n"] for b in again.batches(7)] == [1, 3]
    assert again.batches(7)[0].job == JOB
    assert again.size == spool.size > 0
    again.add(JOB, [{"n": 4}])                     # numbering carries on
    assert [b.results[0]["n"] for b in again.batches(7)] == [1, 3, 4]


def test_spool_cap_and_removal(tmp_path):
    spool = Spool(tmp_path, max_bytes=200)
    assert not spool.full()
    while not spool.full():
        spool.add(JOB, [{"pad": "x" * 50}])
    first = spool.batches(7)[0]
    spool.remove(first.path)
    assert spool.size < 200 + 100
    assert spool.drop_job(7) >= 1
    assert spool.size == 0 and spool.batches() == [] and spool.pending(7) == 0


def test_spool_drops_unreadable_files(tmp_path):
    spool = Spool(tmp_path, max_bytes=10_000)
    spool.add(JOB, [{"n": 1}])
    (tmp_path / "7" / "0000000099.json").write_text("{not json", encoding="utf-8")
    assert [b.results for b in spool.batches(7)] == [[{"n": 1}]]
    assert spool.pending(7) == 1


def test_backoff_grows_to_a_cap():
    assert 0.5 <= backoff(1) <= 1
    assert 4 <= backoff(4) <= 8
    assert backoff(30) <= 60


def _client(handler):
    return AgentClient("https://central.example", "mma_x", transport=httpx.MockTransport(handler))


@pytest.mark.parametrize("status, error", [(409, LeaseLost), (401, AuthError), (422, Rejected),
                                            (404, Rejected)])
async def test_errors_are_sorted_by_what_the_agent_should_do(status, error):
    api = _client(lambda req: httpx.Response(status, json={"detail": "nope"}))
    with pytest.raises(error):
        await api.heartbeat(JOB, retry_for=30)


async def test_outages_are_retried_until_the_window_closes(monkeypatch):
    calls = []

    def handler(req):
        calls.append(req)
        if len(calls) < 3:
            return httpx.Response(503, json={"detail": "busy"})
        return httpx.Response(200, json={"action": "continue"})

    async def no_sleep(_):
        return None
    monkeypatch.setattr(client_mod.asyncio, "sleep", no_sleep)
    monkeypatch.setattr(client_mod, "backoff", lambda attempt: 0.0)
    api = _client(handler)
    assert await api.heartbeat(JOB, retry_for=30, files_seen=3) == "continue"
    assert len(calls) == 3
    assert calls[-1].headers["Authorization"] == "Bearer mma_x"
    assert b'"lease_id":"abc"' in calls[-1].content.replace(b" ", b"")


async def test_no_retry_window_fails_at_once():
    def handler(req):
        raise httpx.ConnectError("down")
    with pytest.raises(Unavailable):
        await _client(handler).results(JOB, [{"x": 1}])


async def test_claim_with_nothing_to_do_is_none():
    api = _client(lambda req: httpx.Response(204))
    assert await api.claim() is None


async def test_presigned_upload_carries_no_agent_token(monkeypatch):
    seen = []
    real_client = httpx.AsyncClient

    class Recording(real_client):
        def __init__(self, *a, **k):
            k["transport"] = httpx.MockTransport(lambda req: seen.append(req) or httpx.Response(200))
            super().__init__(*a, **k)
    monkeypatch.setattr(client_mod.httpx, "AsyncClient", Recording)
    api = AgentClient("https://central.example", "mma_secret")

    async def body():
        yield b"abc"
    await api.put_upload(JOB, {"url": "https://bucket.example/k?sig=1", "headers": {}}, body(), 3)
    await api.put_upload(JOB, {"url": "/agent/v1/jobs/7/uploads/u", "headers": {}}, body(), 3)
    assert "Authorization" not in seen[0].headers and seen[0].url.host == "bucket.example"
    assert seen[1].headers["Authorization"] == "Bearer mma_secret"
    assert seen[1].url.params["lease_id"] == "abc"


@pytest.mark.skipif(not hasattr(__import__("signal"), "SIGSTOP"), reason="POSIX signals only")
def test_crawl_pauses_while_the_spool_is_full(tmp_path, monkeypatch):
    import signal
    from types import SimpleNamespace
    from app.agent import worker

    sent = []
    monkeypatch.setattr(worker.os, "kill", lambda pid, sig: sent.append(sig))
    spool = Spool(tmp_path, max_bytes=100)
    run = worker.JobRun.__new__(worker.JobRun)
    run.spool, run._paused, run.logs, run.job = spool, False, [], {"job_id": 7}
    run._proc = SimpleNamespace(pid=123, is_alive=lambda: True)

    run._pause_if_full()
    assert sent == []
    path = spool.add(JOB, [{"pad": "x" * 200}])
    run._pause_if_full()
    run._pause_if_full()                     # once is enough
    assert sent == [signal.SIGSTOP] and run._paused
    spool.remove(path)
    run._pause_if_full()
    assert sent == [signal.SIGSTOP, signal.SIGCONT] and not run._paused
    assert any("paused" in e["message"] for e in run.logs)
