import json

from stt_hub.backends.fake import FakeBackend
from stt_hub.worker.client import WorkerHttpClient


def test_worker_client_sends_auth_identity_and_lease(monkeypatch):
    calls = []

    def transport(url, method, headers, body, timeout):
        calls.append((url, method, headers, body, timeout))
        if url.endswith("/claim"):
            return 200, {}, json.dumps({"lease_token": "lease-1", "job": {"id": "job-1", "source": {"type": "upload"}}}).encode()
        return 200, {}, b"{}"

    client = WorkerHttpClient("http://control", "worker-1", "secret", transport=transport)
    lease = client.claim(wait_seconds=7)
    client.start(lease.job.id, lease.lease_token)
    client.progress(lease.job.id, lease.lease_token, 0.4, stage="running")
    client.complete(lease.job.id, lease.lease_token, FakeBackend(text="ok").transcribe(__file__, lease.job.options))

    assert lease.lease_token == "lease-1"
    assert all(call[2]["Authorization"] == "Bearer secret" for call in calls)
    assert all(call[2]["X-Worker-ID"] == "worker-1" for call in calls)
    mutation_urls = [call[0] for call in calls if "/start" in call[0] or "/progress" in call[0] or "/complete" in call[0]]
    assert mutation_urls and all("worker_id=worker-1" in url for url in mutation_urls)
    assert all(call[2]["X-Lease-Token"] == "lease-1" for call in calls if "/claim" not in call[0])
