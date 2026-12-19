"""J4 unit layer: the Worker's internal HTTP client and the real wire contract.

Two layers:

* ``HttpInternalClient`` over ``httpx.MockTransport`` - the exact headers, paths
  and body shapes it sends, and how it classifies a refusal versus a transport
  failure. No socket is opened (the suite's egress guard would refuse one).
* the *same client* over ``httpx.ASGITransport`` against the real application
  object - so the Worker half and the Server half are exercised against each
  other's actual implementation, without a server process. The full
  broker + server-process slice is ``tests/integration/``.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from stt_hub.config import Settings
from stt_hub.server import execution_store as es
from stt_hub.server import internal_api as ia
from stt_hub.server.app import create_app
from stt_hub.worker.client import HttpInternalClient, InternalResponse, InternalTransportError

CLIENT_TOKEN = "placeholder-client-token"
WORKER_ID = "w1"
WORKER_TOKEN = "placeholder-worker-token"
INCARNATION = "inc_" + "a" * 32


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def client_for(handler: Any) -> HttpInternalClient:
    transport = httpx.MockTransport(handler)
    async_client = httpx.AsyncClient(transport=transport, base_url="http://internal.invalid")
    return HttpInternalClient(
        base_url="http://internal.invalid",
        worker_id=WORKER_ID,
        worker_token=WORKER_TOKEN,
        client=async_client,
    )


def test_every_request_carries_the_worker_headers_and_a_fresh_body() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"action": "execute", "attempt_id": "att_" + "1" * 32})

    client = client_for(handler)
    response = run(
        client.begin(
            command_id="cmd_" + "a" * 32,
            job_id="tr_" + "b" * 32,
            incarnation=INCARNATION,
            start_request_id="sr_1",
            capabilities={"word_timestamps": False, "diarization": True, "models": ["m"]},
            broker={"stream": "S", "consumer": "C", "delivery_count": 2, "redelivered": True},
        )
    )

    assert response.ok and response.action == "execute"
    request = seen[0]
    assert request.headers[ia.WORKER_ID_HEADER] == WORKER_ID
    assert request.headers["Authorization"] == f"Bearer {WORKER_TOKEN}"
    assert request.headers[ia.PROTOCOL_VERSION_HEADER] == ia.PROTOCOL_VERSION
    assert request.url.path == "/internal/v1/attempts/begin"
    body = json.loads(request.content)
    assert body["protocol_version"] == "1"
    assert body["worker_id"] == WORKER_ID
    assert body["broker"]["delivery_count"] == 2
    run(client.aclose())


def test_a_transport_failure_is_a_typed_error_and_never_a_response() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("placeholder")

    client = client_for(handler)
    with pytest.raises(InternalTransportError) as caught:
        run(client.command("cmd_" + "a" * 32))
    # Only the failure class travels; a URL can never appear in the message.
    assert "internal.invalid" not in str(caught.value)
    run(client.aclose())


def test_refusals_map_to_the_internal_code_and_state() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            409,
            json={"error": {"code": "stale_attempt"}, "job_state": "processing", "command_state": "sent"},
        )

    client = client_for(handler)
    response = run(client.progress("att_" + "1" * 32, 0.5))
    assert response.status == 409
    assert response.code == "stale_attempt"
    assert response.job_terminal is False
    assert response.command_terminal is False
    assert response.safe_summary()["code"] == "stale_attempt"
    run(client.aclose())


def test_terminal_flags_and_safe_summary_are_derived_from_the_body() -> None:
    response = InternalResponse(
        409,
        {
            "error": {"code": "terminal_job", "retryable": False},
            "job_state": "completed",
            "command_state": "satisfied",
            "sha256": "a" * 64,
        },
    )
    assert response.job_terminal is True
    assert response.command_terminal is True
    # The safe summary carries states and the code, never the hash.
    assert "sha256" not in response.safe_summary()


def test_complete_requires_exactly_one_payload_shape() -> None:
    client = client_for(lambda request: httpx.Response(500))
    with pytest.raises(ValueError):
        run(client.complete("att_" + "1" * 32))
    with pytest.raises(ValueError):
        run(client.complete("att_" + "1" * 32, result={}, artifact={}))
    run(client.aclose())


def test_the_token_never_appears_in_a_rendering() -> None:
    client = HttpInternalClient(
        base_url="http://internal.invalid",
        worker_id=WORKER_ID,
        worker_token=WORKER_TOKEN,
    )
    # The client must hold the credential to present it, so the guarantee is
    # that no *rendering* of it carries the token or the URL.
    assert WORKER_TOKEN not in repr(client)
    assert "internal.invalid" not in repr(client)
    assert "configured" in repr(client)


# --------------------------------------------------------------------------- #
# The two halves against each other, over ASGI (no socket, no server process)
# --------------------------------------------------------------------------- #


def make_settings(tmp_path: Path) -> Settings:
    return Settings(
        client_token=CLIENT_TOKEN,
        client_id="client-alpha",
        db_path=str(tmp_path / "worker-wire.sqlite3"),
        storage_root=str(tmp_path / "storage"),
        nyralei_base_url="http://nyralei.invalid",
        worker_id=WORKER_ID,
        worker_token=WORKER_TOKEN,
    )


def test_the_worker_client_drives_the_real_internal_api(tmp_path: Path) -> None:
    app = create_app(make_settings(tmp_path))
    database = app.state.database
    command_id = es.new_command_id()
    job_id = "tr_" + uuid.uuid4().hex
    payload = es.command_payload_json(
        command_id=command_id, job_id=job_id, source_type="upload", model="synthetic-v1"
    )
    es.accept_command(
        database,
        client_id="client-alpha",
        source_type="upload",
        source_locator_json=json.dumps({"kind": "file", "key": "inputs/placeholder.bin"}),
        model="synthetic-v1",
        outbox_payload_json=payload,
        job_id=job_id,
        command_id=command_id,
    )

    async def drive() -> dict[str, Any]:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://internal.invalid"
        ) as http:
            client = HttpInternalClient(
                base_url="http://internal.invalid",
                worker_id=WORKER_ID,
                worker_token=WORKER_TOKEN,
                client=http,
            )
            begin = await client.begin(
                command_id=command_id,
                job_id=job_id,
                incarnation=INCARNATION,
                start_request_id="sr_" + uuid.uuid4().hex,
                capabilities={"word_timestamps": False, "diarization": True, "models": ["synthetic-v1"]},
                broker={"stream": "STT_TASKS", "consumer": "stt-worker", "delivery_count": 1, "redelivered": False},
            )
            attempt_id = begin.body["attempt_id"]
            source = await client.source(attempt_id)
            progress = await client.progress(attempt_id, 0.5)
            status = await client.status(
                phase="working", incarnation=INCARNATION, capabilities={"diarization": True}, current_command_id=command_id
            )
            complete = await client.complete(
                attempt_id,
                result={
                    "text": "placeholder transcript body",
                    "language": "und",
                    "segments": [{"text": "placeholder segment", "start": None, "end": None, "speaker": None}],
                    "alignment_precision": "none",
                    "backend": "synthetic",
                    "model": "synthetic-v1",
                    "schema_version": "2",
                },
            )
            recovery = await client.command(command_id)
            return {
                "begin": begin,
                "source": source,
                "progress": progress,
                "status": status,
                "complete": complete,
                "recovery": recovery,
            }

    result = run(drive())
    assert result["begin"].ok and result["begin"].action == "execute"
    assert result["source"].ok and result["source"].body["source"]["expires_at"]
    assert result["progress"].ok
    assert result["status"].ok
    assert result["complete"].ok and result["complete"].action == "accepted"
    assert result["recovery"].body["action"] == "skip"
    assert database.get_job(job_id)["status"] == "completed"
    # The Worker observation written through the real route is the latest one.
    observation = es.get_worker_observation(database.connection, WORKER_ID)
    assert observation["incarnation"] == INCARNATION
