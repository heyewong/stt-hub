"""J5 ``source-content`` negative and positive paths (J5-R1-08).

The byte-serving route is the one place this Server hands media to a Worker, and
its only authentication is a short-lived **source grant** bound to one attempt.
Every refusal below is a frozen internal ``source_unavailable`` (the Worker's
documented refresh trigger, protocol-v1 section 7) and none of them may read a
byte or echo a locator. The single positive case proves the grant actually
works: 200, the exact stored bytes, ``no-store``.

The cases were originally constructed by the J5 reviewer as ad-hoc probes; they
are frozen here so the boundary is a repository regression rather than a
one-off observation.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from stt_hub.server import internal_api as ia
from stt_hub.server.app import create_app
from stt_hub.source_grants import SourceGrantIssuer

from test_internal_api import (  # noqa: E402 - same directory, tests/ on sys.path
    BASE,
    WORKER_TOKEN,
    accept_command,
    app,  # noqa: F401 - fixture re-export
    begin_body,
    client,  # noqa: F401 - fixture re-export
    do_begin,
    make_settings,
    worker_headers,
)

AUDIO = b"RIFF" + bytes(range(32)) * 4


def _storage_dir(app: Any) -> Path:
    return Path(app.state.settings.storage_dir)


def _provision_with_source_file(
    app: Any,
    *,
    source_type: str = "upload",
    locator: dict[str, Any] | None = None,
) -> tuple[str, str, str]:
    """A current attempt whose Job has a real stored source file.

    Returns ``(job_id, attempt_id, relative_path)``. The file is written under the
    configured storage root, which is what the content route resolves against.
    """
    relative = f"inputs/{'x' * 8}/source.bin"
    target = _storage_dir(app) / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(AUDIO)
    document = locator if locator is not None else {"rel_path": relative}
    command_id, job_id = accept_command(
        app,
        source_type=source_type,
        source_locator_json=json.dumps(document),
    )
    response = do_begin(client_for(app), begin_body(command_id, job_id))
    assert response.status_code == 200, response.text
    return job_id, response.json()["attempt_id"], relative


def client_for(app: Any) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


def _attempt_row(app: Any, attempt_id: str) -> Any:
    return app.state.deps.database.connection.execute(
        "SELECT job_id, command_id FROM attempts WHERE id=?", (attempt_id,)
    ).fetchone()


def _grant_token(
    app: Any,
    attempt_id: str,
    *,
    ttl: float = 300.0,
    now: Any = None,
    source_type: str = "upload",
) -> str:
    """A signed grant for ``attempt_id``, exactly as the source route would issue."""
    row = _attempt_row(app, attempt_id)
    document = SourceGrantIssuer.from_settings(app.state.settings).issue(
        job_id=row["job_id"],
        attempt_id=attempt_id,
        source_type=source_type,
        ttl_seconds=ttl,
        now=now,
    )
    assert document is not None, "the test app must have a grant signing secret"
    return document["token"]


def _post_content(
    client: TestClient, attempt_id: str, *, headers: dict[str, str] | None = None
) -> Any:
    return client.post(
        f"{BASE}/attempts/{attempt_id}/source-content",
        headers=headers or {},
    )


# --------------------------------------------------------------------------- #
# Refusals: none of these may serve a byte
# --------------------------------------------------------------------------- #


def test_source_content_requires_a_grant_at_all(app: Any) -> None:
    """No ``Authorization`` header -> ``source_unavailable``."""
    _, attempt_id, _ = _provision_with_source_file(app)
    response = _post_content(client_for(app), attempt_id)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "source_unavailable"
    assert AUDIO not in response.content


def test_source_content_refuses_the_worker_bearer_token(app: Any) -> None:
    """The Worker's own long-lived credential is **not** a source grant."""
    _, attempt_id, _ = _provision_with_source_file(app)
    response = _post_content(
        client_for(app),
        attempt_id,
        headers={**worker_headers()},
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "source_unavailable"


def test_source_content_refuses_a_malformed_or_forged_grant(app: Any) -> None:
    _, attempt_id, _ = _provision_with_source_file(app)
    client = client_for(app)
    for header in (
        "SourceGrant",
        "SourceGrant not-a-token",
        "SourceGrant sg1.only-two-parts",
        "SourceGrant sg0.eyJhIjoxfQ.c2ln",
        "SourceGrant sg1.bm90LWpzb24.c2ln",
        "Bearer " + WORKER_TOKEN,
    ):
        response = _post_content(client, attempt_id, headers={"Authorization": header})
        assert response.status_code == 409, header
        assert response.json()["error"]["code"] == "source_unavailable", header
        assert AUDIO not in response.content, header


def test_source_content_refuses_a_grant_bound_to_another_attempt(app: Any) -> None:
    """A valid grant is bound to its attempt: using it elsewhere is refused."""
    _, first_attempt, _ = _provision_with_source_file(app)
    token = _grant_token(app, first_attempt)
    # A second attempt of the same Job (a fresh delivery supersedes the first).
    row = _attempt_row(app, first_attempt)
    command_id, job_id = row["command_id"], row["job_id"]
    second = do_begin(
        client_for(app),
        begin_body(command_id, job_id, incarnation="inc_" + "9" * 32),
    )
    assert second.status_code == 200, second.text
    other_attempt = second.json()["attempt_id"]
    assert other_attempt != first_attempt

    response = _post_content(
        client_for(app), other_attempt, headers={"Authorization": f"SourceGrant {token}"}
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "source_unavailable"
    assert AUDIO not in response.content


def test_source_content_refuses_an_expired_grant(app: Any) -> None:
    _, attempt_id, _ = _provision_with_source_file(app)
    from datetime import datetime, timedelta, timezone

    token = _grant_token(
        app,
        attempt_id,
        ttl=300.0,
        now=datetime.now(timezone.utc) - timedelta(hours=2),
    )
    response = _post_content(
        client_for(app),
        attempt_id,
        headers={"Authorization": f"SourceGrant {token}"},
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "source_unavailable"


def test_source_content_refuses_a_traversal_or_absolute_locator(app: Any) -> None:
    """A locator that escapes the storage root (or is absolute) serves nothing."""
    for locator in (
        {"rel_path": "../../outside.bin"},
        {"rel_path": "/etc/hostname"},
        {"rel_path": "inputs/../../../outside.bin"},
        {"rel_path": "inputs\\..\\..\\outside.bin"},
        {"rel_path": "inputs/\x00/source.bin"},
        {"kind": "file", "key": "inputs/placeholder.bin"},  # no rel_path at all
    ):
        _, attempt_id, _ = _provision_with_source_file(app, locator=locator)
        token = _grant_token(app, attempt_id)
        response = _post_content(
            client_for(app),
            attempt_id,
            headers={"Authorization": f"SourceGrant {token}"},
        )
        assert response.status_code == 409, locator
        assert response.json()["error"]["code"] == "source_unavailable", locator
        assert AUDIO not in response.content, locator


def test_source_content_refuses_a_symlink_that_escapes_the_storage_root(
    tmp_path: Path,
) -> None:
    """A clean-looking relative path whose target resolves outside is refused."""
    application = create_app(make_settings(tmp_path))
    try:
        outsider = tmp_path / "outsider.bin"
        outsider.write_bytes(AUDIO)
        link = _storage_dir(application) / "inputs" / "link.bin"
        link.parent.mkdir(parents=True, exist_ok=True)
        link.symlink_to(outsider)

        command_id, job_id = accept_command(
            application,
            source_locator_json=json.dumps({"rel_path": "inputs/link.bin"}),
        )
        begun = do_begin(
            client_for(application), begin_body(command_id, job_id)
        )
        attempt_id = begun.json()["attempt_id"]
        token = _grant_token(application, attempt_id)
        response = _post_content(
            client_for(application),
            attempt_id,
            headers={"Authorization": f"SourceGrant {token}"},
        )
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "source_unavailable"
        assert AUDIO not in response.content
    finally:
        application.state.database.close()


def test_source_content_refuses_to_proxy_a_garage_object(app: Any) -> None:
    """A ``garage`` Job is served by its presigned URL, never proxied here."""
    _, attempt_id, _ = _provision_with_source_file(app, source_type="garage")
    token = _grant_token(app, attempt_id)
    response = _post_content(
        client_for(app),
        attempt_id,
        headers={"Authorization": f"SourceGrant {token}"},
    )
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "source_unavailable"


def test_source_content_with_no_signing_secret_fails_closed(tmp_path: Path) -> None:
    """No grant secret configured -> no grant is issued and none is verifiable."""
    application = create_app(make_settings(tmp_path, worker_token=None, source_grant_secret=None))
    try:
        _, job_id = accept_command(application)
        # Without a Worker token there is no authenticated begin either, so drive
        # the store directly to get a current attempt.
        from stt_hub.server import execution_store as es

        command = es.read_command_for_job(application.state.database, job_id)
        result = es.begin_attempt(
            application.state.database,
            command_id=command["id"],
            job_id=job_id,
            worker_id="w1",
            incarnation="inc_" + "a" * 32,
            start_request_id="sr_" + "b" * 12,
            delivery_count=1,
            redelivered=False,
        )
        attempt_id = result.attempt_id
        # The issuer refuses to issue, so there is nothing to present; a made-up
        # token cannot verify either.
        assert SourceGrantIssuer.from_settings(application.state.settings).issue(
            job_id=job_id, attempt_id=attempt_id, source_type="upload", ttl_seconds=60
        ) is None
        response = _post_content(
            client_for(application),
            attempt_id,
            headers={"Authorization": "SourceGrant sg1.e30.c2ln"},
        )
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "source_unavailable"
    finally:
        application.state.database.close()


# --------------------------------------------------------------------------- #
# The positive path
# --------------------------------------------------------------------------- #


def test_a_valid_grant_serves_the_exact_bytes_with_no_store(app: Any) -> None:
    """The happy path: same bytes, ``no-store``, and the URL the route issued."""
    job_id, attempt_id, _ = _provision_with_source_file(app)
    client = client_for(app)
    source = client.post(
        f"{BASE}/attempts/{attempt_id}/source",
        json={"protocol_version": "1"},
        headers=worker_headers(),
    )
    assert source.status_code == 200, source.text
    document = source.json()["source"]
    assert document["content_url"] == ia.SOURCE_CONTENT_PATH.format(attempt_id=attempt_id)

    response = client.post(
        f"{BASE}{document['content_url']}",
        headers={"Authorization": f"SourceGrant {document['authorization']['token']}"},
    )
    assert response.status_code == 200, response.text
    assert response.content == AUDIO
    assert response.headers.get("cache-control") == "no-store"
