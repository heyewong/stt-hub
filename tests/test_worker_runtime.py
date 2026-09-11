from pathlib import Path

from stt_hub.backends.fake import FakeBackend
from stt_hub.backends.protocol import BackendCapabilities, TranscriptionResult
from stt_hub.worker.models import JobLease, WorkerJob, WorkerSettings
from stt_hub.worker.runtime import WorkerRuntime


class RecordingClient:
    def __init__(self, input_bytes=b"audio"):
        self.input_bytes_value = input_bytes
        self.events = []
        self.lease = JobLease(WorkerJob(id="job-1", source={"type": "upload"}), "lease-1")

    def register(self, capabilities, **kwargs):
        self.events.append(("register", capabilities, kwargs))
        return {}

    def claim(self, **kwargs):
        self.events.append(("claim", kwargs))
        return self.lease

    def input_bytes(self, job_id, lease_token):
        self.events.append(("input", job_id, lease_token))
        return self.input_bytes_value

    def start(self, job_id, lease_token):
        self.events.append(("start", job_id, lease_token))
        return {}

    def progress(self, job_id, lease_token, value, stage=None):
        self.events.append(("progress", value, stage))
        return {}

    def complete(self, job_id, lease_token, result):
        self.events.append(("complete", result))
        return {}

    def fail(self, job_id, lease_token, **kwargs):
        self.events.append(("fail", kwargs))
        return {}

    def heartbeat(self, **kwargs):
        self.events.append(("heartbeat", kwargs))
        return {}


def settings(tmp_path):
    return WorkerSettings("http://control", "worker-1", "secret", heartbeat_interval_seconds=60)


def test_runtime_registers_claims_and_completes(tmp_path):
    client = RecordingClient()
    backend = FakeBackend(text="hello")
    runtime = WorkerRuntime(client, backend, settings=settings(tmp_path), input_directory=tmp_path)
    assert runtime.run_once(wait_seconds=0) is True
    kinds = [event[0] for event in client.events]
    assert kinds[:3] == ["register", "claim", "start"]
    assert "complete" in kinds
    assert backend.calls and not list(tmp_path.glob("job-1.*"))


def test_runtime_reports_backend_failure(tmp_path):
    class BrokenBackend(FakeBackend):
        def transcribe(self, *args, **kwargs):
            raise RuntimeError("boom")

    client = RecordingClient()
    runtime = WorkerRuntime(client, BrokenBackend(), settings=settings(tmp_path), input_directory=tmp_path)
    runtime.run_once(wait_seconds=0)
    failures = [event for event in client.events if event[0] == "fail"]
    assert failures and failures[0][1]["code"] == "backend_error"
