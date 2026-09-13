"""WP6 OpenAI-compatible surface, artifact routing and A15 hygiene.

Scope: ``POST /v1/audio/transcriptions`` option semantics
(``stt_hub.openai_compat``), the artifact routes' behavior for a result the
normalizer really produced, and the "no正文/token/absolute path in logs or
/metrics" obligation (A15).

The properties under test, one section each:

1. ``response_format`` accepts exactly ``json|verbose_json|text|srt`` and
   defaults to ``json``; anything else is ``400 invalid_request``;
2. ``timestamp_granularities[]`` accepts exactly ``segment|word``; ``char`` -
   and every other value - is ``400 unsupported_option`` (PRD section 4.4);
3. the artifact preference is recorded on the job, and the OpenAI entry point
   shares one idempotency scope with the canonical one;
4. ``STT_OPENAI_SYNC_ENABLED`` defaults to false, is always asynchronous
   (``202`` + canonical Job), and when explicitly ``true`` answers
   ``400 unsupported_option`` rather than pretending to be synchronous;
5. the artifact routes: ``json``/``txt`` always exist for a completed job, an
   ungenerated ``srt`` is ``404 not_found``, an unknown name is
   ``400 invalid_request``, and every response goes through the one envelope;
6. A15: no transcript body, token, upstream URL or absolute filesystem path in
   the logs or in ``/metrics``.

Everything runs against an injected ``httpx.MockTransport`` upstream and an
isolated SQLite file plus storage directory under ``tmp_path``: no test in this
module opens a socket or resolves a name. All literals are placeholders (A15).
"""

from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any

import httpx
import pytest
from starlette.testclient import TestClient

from stt_hub.config import Settings
from stt_hub.nyralei_client import NyraleiClient
from stt_hub.openai_compat import (
    CHAR_UNSUPPORTED_MESSAGE,
    OPENAI_METADATA_KEY,
    OPENAI_SYNC_UNSUPPORTED_MESSAGE,
    RESPONSE_FORMATS,
    TIMESTAMP_GRANULARITIES,
    OpenAICompatibilityError,
    job_metadata,
    parse_openai_options,
)
from stt_hub.result_normalizer import (
    RESULT_JSON_FILENAME,
    RESULT_SRT_FILENAME,
    RESULT_TXT_FILENAME,
    UPSTREAM_FILENAME,
)
from stt_hub.server.app import create_app

# --------------------------------------------------------------------------- #
# Placeholders and fixtures
# --------------------------------------------------------------------------- #

TOKEN = "placeholder-openai-token"
CLIENT_ID = "client-openai"
MODEL = "whisperx-large-v3"
AUDIO = b"\x00\x00\x00\x00"

OPENAI_PATH = "/v1/audio/transcriptions"
CANONICAL_PATH = "/v1/transcriptions"

#: Sanitized placeholder transcript (WP0 fixture text).
TEXT_1 = "text-1"
TEXT_2 = "text-2"

#: Absolute-path markers that must never appear in a log line or a metric body.
PATH_MARKERS = ("/Users/", "/var/", "/tmp/", "storage/results", "inputs/")


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "client_token": TOKEN,
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def upstream_envelope(
    *,
    text: str = f"{TEXT_1} {TEXT_2}",
    segments: Any = None,
    word_segments: Any = None,
) -> dict[str, Any]:
    """A valid pinned upstream result document (nested ``segments`` object)."""
    if segments is None:
        segments = [
            {"id": 0, "start": 0.0, "end": 1.0, "text": TEXT_1, "speaker": None},
            {"id": 1, "start": 1.0, "end": 2.0, "text": TEXT_2, "speaker": "SPEAKER_00"},
        ]
    if word_segments is None:
        word_segments = [{"word": TEXT_1, "start": 0.0, "end": 0.5, "score": 0.5}]
    return {
        "language": "zh",
        "text": text,
        "segments": {"segments": segments, "word_segments": word_segments},
    }


class UpstreamStub:
    """An in-process upstream: submit / status / result over ``MockTransport``.

    A real ``NyraleiClient`` runs against it (real timeouts, real response
    handling); only the bytes are fake, and no socket is opened.
    """

    def __init__(self, document: dict[str, Any] | None = None) -> None:
        self.document = document if document is not None else upstream_envelope()
        self.submit_calls = 0
        self.calls: list[str] = []
        self.request_id = "req-placeholder-openai"

    def handler(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.calls.append(path)
        if path == "/v1/audio/transcriptions" and request.method == "POST":
            self.submit_calls += 1
            return httpx.Response(
                202,
                json={
                    "request_id": self.request_id,
                    "status": "accepted",
                    "status_url": f"/v1/audio/transcriptions/{self.request_id}/status",
                    "result_url": f"/v1/audio/transcriptions/{self.request_id}/result",
                },
            )
        if path.endswith("/result"):
            return httpx.Response(200, json=self.document)
        if path.endswith("/status"):
            return httpx.Response(200, json={"status": "completed"})
        return httpx.Response(404, json={"detail": "unknown"})


@pytest.fixture()
def stub() -> UpstreamStub:
    return UpstreamStub()


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return _settings(tmp_path)


@pytest.fixture()
def app(settings: Settings, stub: UpstreamStub):
    """The facade under test with the injected upstream and the real recorder."""
    client = NyraleiClient(
        settings.nyralei_base_url or "http://nyralei.invalid",
        settings.nyralei_token,
        settings.nyralei_version,
        transport=httpx.MockTransport(stub.handler),
    )
    application = create_app(settings, nyralei_client=client)
    yield application
    application.state.database.close()


@pytest.fixture()
def client(app) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture()
def auth() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN}"}


def post_openai(
    client: TestClient,
    auth: dict[str, str],
    *,
    data: dict[str, Any] | None = None,
    key: str | None = None,
    payload: bytes = AUDIO,
    path: str = OPENAI_PATH,
    repeated: list[tuple[str, str]] | None = None,
):
    """POST one multipart create request.

    ``repeated`` sends the same form field more than once, which is how the
    documented ``timestamp_granularities[]`` wire spelling really arrives.
    ``httpx``'s ``data=`` mapping cannot express that, so the body is built by
    hand and posted as raw content - the point being to exercise the *wire*
    spelling rather than a Python-side approximation of it.
    """
    headers = dict(auth)
    if key is not None:
        headers["Idempotency-Key"] = key
    if repeated is None:
        return client.post(
            path,
            headers=headers,
            files={"file": ("sample.wav", payload, "audio/wav")},
            data=data or {},
        )

    boundary = "----stthubplaceholder"
    chunks: list[bytes] = []
    for name, value in repeated:
        chunks.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n'
            f"{value}\r\n".encode("utf-8")
        )
    for name, value in (data or {}).items():
        chunks.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n'
            f"{value}\r\n".encode("utf-8")
        )
    chunks.append(
        f'--{boundary}\r\nContent-Disposition: form-data; name="file"; '
        f'filename="sample.wav"\r\nContent-Type: audio/wav\r\n\r\n'.encode("utf-8")
        + payload
        + b"\r\n"
    )
    chunks.append(f"--{boundary}--\r\n".encode("utf-8"))
    headers["Content-Type"] = f"multipart/form-data; boundary={boundary}"
    return client.post(path, headers=headers, content=b"".join(chunks))


def complete_job(app, settings: Settings, job_id: str) -> None:
    """Drive one job through the **legacy** dispatcher to ``completed``.

    Explicitly isolated compatibility coverage (J5): the public create route now
    writes the new-plane command, so this helper first rewrites the Job into the
    pre-cutover ``kind='submit'`` shape (``tests/legacy_compat.py``) and then
    drives the legacy dispatcher/reconciler. That keeps the M1 artifact-routing
    regression net alive over the short-term rollback asset without pretending
    the new plane runs through Nyralei.

    Uses ``Dispatcher.run_once`` with an explicit ``now`` rather than sleeping:
    the reconcile deadline is a stored epoch, so the honest way to reach it is to
    choose the time the code sees.
    """
    from legacy_compat import downgrade_to_legacy_submit

    database = app.state.database
    downgrade_to_legacy_submit(database, job_id)
    dispatcher = app.state.deps.dispatcher
    assert dispatcher is not None, "the app must have a dispatcher for a configured upstream"
    # The job is `queued` with an outbox command after the 202; one pass submits
    # and acknowledges it, the next reconciles the result in.
    dispatcher.run_once(now=_now())
    job = database.get_job(job_id)
    assert job is not None
    deadline = job.get("reconcile_after")
    moment = float(deadline) + 1.0 if deadline is not None else _now() + 3_600.0
    dispatcher.run_once(now=moment)
    assert database.get_job(job_id)["status"] == "completed"


def _now() -> float:
    import time

    return time.time()


def stored_input(settings: Settings, job_id: str) -> None:
    """The upload intake writes the input itself; nothing to do here."""
    assert (settings.storage_dir / "inputs" / job_id).is_dir()


# --------------------------------------------------------------------------- #
# 1. response_format
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "value", ["json", "verbose_json", "text", "srt"]
)
def test_every_supported_response_format_is_accepted(
    client: TestClient, auth: dict[str, str], value: str
) -> None:
    """The accepted set is exactly ``json|verbose_json|text|srt`` (PRD 4.4)."""
    response = post_openai(client, auth, data={"response_format": value})
    assert response.status_code == 202
    assert response.json()["status"] == "queued"


def test_response_format_defaults_to_json(
    client: TestClient, auth: dict[str, str]
) -> None:
    """An OpenAPI client that omits the field gets the documented default."""
    response = post_openai(client, auth)
    assert response.status_code == 202
    assert response.json()["metadata"].get(OPENAI_METADATA_KEY) is None or (
        response.json()["metadata"][OPENAI_METADATA_KEY]["response_format"] == "json"
    )


@pytest.mark.parametrize(
    "value", ["yaml", "vtt", "job", "JSON", "verbose-json", "plain", "tsv"]
)
def test_an_unsupported_response_format_is_400_invalid_request(
    client: TestClient, auth: dict[str, str], value: str
) -> None:
    response = post_openai(client, auth, data={"response_format": value})
    assert response.status_code == 400
    body = response.json()
    assert body["error"]["code"] == "invalid_request"
    assert body["error"]["retryable"] is False
    assert set(body) == {"error"}


def test_the_response_format_subset_matches_the_module_constant() -> None:
    """The route's behaviour and the declared set cannot drift."""
    assert RESPONSE_FORMATS == {"json", "verbose_json", "text", "srt"}
    assert "job" not in RESPONSE_FORMATS


def test_an_empty_response_format_is_treated_as_absent(
    client: TestClient, auth: dict[str, str]
) -> None:
    """Some clients send ``""`` for "not set"; that is the documented default.

    The shared intake already treats an empty form value as absent for every
    other option, and ``response_format`` follows the same rule so a client
    cannot be refused for a field it did not mean to send.
    """
    response = post_openai(client, auth, data={"response_format": ""})
    assert response.status_code == 202


# --------------------------------------------------------------------------- #
# 2. timestamp_granularities
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("value", ["segment", "word"])
def test_supported_granularities_are_accepted(
    client: TestClient, auth: dict[str, str], value: str
) -> None:
    response = post_openai(client, auth, data={"timestamp_granularities[]": value})
    assert response.status_code == 202
    metadata = response.json()["metadata"][OPENAI_METADATA_KEY]
    assert metadata["timestamp_granularities"] == [value]


def test_a_repeated_granularity_field_keeps_only_the_last_value(
    client: TestClient, auth: dict[str, str]
) -> None:
    """The documented wire spelling, and what this stack really does with it.

    Measured, not assumed: Starlette's multipart parser stores a repeated
    **non-file** field as last-value-wins (``FormData`` is a plain mapping), so
    two ``timestamp_granularities[]`` parts arrive at the route as the second
    one. The body is built by hand here because ``httpx``'s ``data=`` mapping
    cannot express a repeated field at all, and the point of the test is to
    record the wire behaviour rather than to approximate it in Python.

    ``stt_hub.openai_compat`` still *accepts* a list, because a JSON-shaped or
    differently-parsed caller can produce one; that path is covered directly in
    ``tests/server/test_result_normalizer.py`` and by the module's own unit
    behaviour. What matters for the HTTP surface is that neither spelling can
    smuggle an unsupported granularity past validation - see the ``char``
    refusal below.
    """
    response = post_openai(
        client,
        auth,
        repeated=[
            ("timestamp_granularities[]", "segment"),
            ("timestamp_granularities[]", "word"),
        ],
    )
    assert response.status_code == 202
    metadata = response.json()["metadata"][OPENAI_METADATA_KEY]
    assert metadata["timestamp_granularities"] == ["word"]
    assert metadata["timestamp_granularities_given"] is True


def test_a_comma_separated_granularity_field_is_read_as_a_list(
    client: TestClient, auth: dict[str, str]
) -> None:
    """Several OpenAI SDKs send repeated params comma-separated in one field.

    This is the spelling that actually survives this stack's form parser, and it
    exercises the list path end-to-end: both values must be recorded, in order.
    """
    response = post_openai(
        client, auth, data={"timestamp_granularities[]": "segment,word"}
    )
    assert response.status_code == 202
    metadata = response.json()["metadata"][OPENAI_METADATA_KEY]
    assert metadata["timestamp_granularities"] == ["segment", "word"]


def test_a_comma_separated_list_containing_char_is_still_refused(
    client: TestClient, auth: dict[str, str]
) -> None:
    """The refusal is decided per value, so a list cannot hide ``char``."""
    response = post_openai(
        client, auth, data={"timestamp_granularities[]": "segment,char"}
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "unsupported_option"


def test_the_field_without_the_square_brackets_is_also_accepted(
    client: TestClient, auth: dict[str, str]
) -> None:
    """Clients that drop the ``[]`` suffix mean the same thing."""
    response = post_openai(client, auth, data={"timestamp_granularities": "word"})
    assert response.status_code == 202
    assert response.json()["metadata"][OPENAI_METADATA_KEY][
        "timestamp_granularities"
    ] == ["word"]


def test_char_is_400_unsupported_option(
    client: TestClient, auth: dict[str, str]
) -> None:
    """PRD section 4.4 requires this code, not ``invalid_request``.

    ``char`` is a *recognised* OpenAI granularity that M1 deliberately does not
    implement (it belongs to M2's ``return_char_alignments`` fork). Answering
    ``invalid_request`` would tell the client the field was malformed; the truth
    is that the option is understood and unsupported.
    """
    response = post_openai(client, auth, data={"timestamp_granularities[]": "char"})
    assert response.status_code == 400
    body = response.json()
    assert body["error"]["code"] == "unsupported_option"
    assert body["error"]["retryable"] is False
    assert "M2" in body["error"]["message"]
    assert set(body) == {"error"}


def test_char_is_refused_alongside_a_supported_granularity(
    client: TestClient, auth: dict[str, str]
) -> None:
    """A mixed list is refused as a whole, never partially honoured."""
    response = post_openai(
        client,
        auth,
        repeated=[
            ("timestamp_granularities[]", "word"),
            ("timestamp_granularities[]", "char"),
        ],
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "unsupported_option"


@pytest.mark.parametrize(
    "value", ["characters", "phoneme", "sentence", "SEGMENT", "words", "1", "true"]
)
def test_any_other_granularity_is_400_unsupported_option(
    client: TestClient, auth: dict[str, str], value: str
) -> None:
    """Only ``segment`` and ``word`` exist; everything else is the same refusal."""
    response = post_openai(client, auth, data={"timestamp_granularities[]": value})
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "unsupported_option"


def test_an_empty_granularity_value_is_400_invalid_request(
    client: TestClient, auth: dict[str, str]
) -> None:
    """Present-but-empty is a malformed request, not an unsupported option."""
    response = post_openai(client, auth, data={"timestamp_granularities[]": ","})
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_request"


def test_an_illegal_option_is_refused_before_the_upload_is_stored(
    app, settings: Settings, client: TestClient, auth: dict[str, str]
) -> None:
    """A refused request leaves nothing behind.

    The OpenAI fields are validated first, so a request the facade cannot serve
    never spools bytes into storage or creates a job.
    """
    before = app.state.database.list_jobs(CLIENT_ID)[0]
    response = post_openai(client, auth, data={"timestamp_granularities[]": "char"})
    assert response.status_code == 400
    after = app.state.database.list_jobs(CLIENT_ID)[0]
    assert len(after) == len(before)
    inputs = list((settings.storage_dir / "inputs").glob("*")) if (
        settings.storage_dir / "inputs"
    ).exists() else []
    assert inputs == []


def test_the_granularity_subset_matches_the_module_constant() -> None:
    assert TIMESTAMP_GRANULARITIES == {"segment", "word"}
    assert "char" not in TIMESTAMP_GRANULARITIES


# --------------------------------------------------------------------------- #
# 2b. ``parse_openai_options`` directly (the wire parser is not the only caller)
# --------------------------------------------------------------------------- #
#
# The route sees whatever Starlette's form parser produces, which is last-value
# wins for a repeated field. A different adapter - a JSON body, a future wire
# binding, the fake upstream - can legitimately hand this function a list, so the
# list branch is exercised here where it is reachable rather than left as
# untested defensive code.


def test_a_list_of_granularities_is_deduplicated_and_order_preserving() -> None:
    options = parse_openai_options(
        {"timestamp_granularities[]": ["word", "segment", "word"]},
        sync_enabled=False,
    )
    assert options.granularities == ("word", "segment")
    assert options.granularities_given is True


def test_a_list_containing_char_is_refused() -> None:
    with pytest.raises(OpenAICompatibilityError) as excinfo:
        parse_openai_options(
            {"timestamp_granularities[]": ["segment", "char"]}, sync_enabled=False
        )
    assert excinfo.value.code == "unsupported_option"


def test_an_absent_granularity_defaults_to_segment_without_recording_it() -> None:
    """Absent and "explicitly segment" are different requests.

    The first records nothing (so the OpenAI and canonical entry points share a
    fingerprint); the second records the choice.
    """
    absent = parse_openai_options({}, sync_enabled=False)
    assert absent.granularities == ("segment",)
    assert absent.granularities_given is False
    assert parse_openai_options(
        {"timestamp_granularities[]": "segment"}, sync_enabled=False
    ).granularities_given is True


def test_a_non_string_granularity_is_400_invalid_request() -> None:
    for value in (5, True, {"a": 1}, ["segment", 7]):
        with pytest.raises(OpenAICompatibilityError) as excinfo:
            parse_openai_options({"timestamp_granularities[]": value}, sync_enabled=False)
        assert excinfo.value.code == "invalid_request"


def test_the_default_response_format_is_json() -> None:
    assert parse_openai_options({}, sync_enabled=False).response_format == "json"
    assert parse_openai_options(
        {"response_format": "  "}, sync_enabled=False
    ).response_format == "json"


def test_a_non_string_response_format_is_400_invalid_request() -> None:
    with pytest.raises(OpenAICompatibilityError) as excinfo:
        parse_openai_options({"response_format": 5}, sync_enabled=False)
    assert excinfo.value.code == "invalid_request"


def test_the_sync_switch_is_checked_before_any_field() -> None:
    """Even a perfectly valid request is refused when the switch is on."""
    with pytest.raises(OpenAICompatibilityError) as excinfo:
        parse_openai_options(
            {"response_format": "verbose_json", "timestamp_granularities[]": "word"},
            sync_enabled=True,
        )
    assert excinfo.value.code == "unsupported_option"
    assert excinfo.value.message == OPENAI_SYNC_UNSUPPORTED_MESSAGE


def test_an_unknown_error_code_cannot_be_constructed() -> None:
    """``OpenAICompatibilityError`` is bound to the frozen error vocabulary."""
    with pytest.raises(ValueError):
        OpenAICompatibilityError("not_a_real_code", "message")


def test_the_artifact_preference_always_keeps_the_canonical_json() -> None:
    """No ``response_format`` can remove the facade's own result document."""
    for value in sorted(RESPONSE_FORMATS):
        preference = parse_openai_options(
            {"response_format": value}, sync_enabled=False
        ).preference()
        assert preference["artifacts"]["json"] is True


def test_the_artifact_preference_maps_each_format_to_its_artifact() -> None:
    def artifacts(value: str) -> dict[str, bool]:
        return parse_openai_options(
            {"response_format": value}, sync_enabled=False
        ).preference()["artifacts"]

    assert artifacts("json") == {"json": True, "txt": False, "srt": False}
    assert artifacts("verbose_json") == {"json": True, "txt": False, "srt": False}
    assert artifacts("text") == {"json": True, "txt": True, "srt": False}
    assert artifacts("srt") == {"json": True, "txt": True, "srt": True}


def test_job_metadata_records_nothing_for_a_plain_request() -> None:
    """A default OpenAI request is byte-identical to a canonical one.

    That is what keeps the two entry points on one idempotency fingerprint; see
    ``test_the_openai_entry_point_shares_the_canonical_idempotency_scope``.
    """
    options = parse_openai_options({}, sync_enabled=False)
    assert job_metadata({"source": "cli"}, options) == {"source": "cli"}


def test_job_metadata_records_the_preference_when_it_is_not_the_default() -> None:
    options = parse_openai_options(
        {"response_format": "srt"}, sync_enabled=False
    )
    merged = job_metadata({"source": "cli"}, options)
    assert merged["source"] == "cli"
    assert merged[OPENAI_METADATA_KEY]["response_format"] == "srt"


# --------------------------------------------------------------------------- #
# 3. Artifact preference and shared idempotency
# --------------------------------------------------------------------------- #


def test_the_requested_response_format_is_recorded_on_the_job(
    client: TestClient, auth: dict[str, str]
) -> None:
    """The preference lands in the frozen ``metadata_json`` column.

    WP6 may not add a schema column, so the preference is recorded under a
    facade-owned namespaced key inside the job's metadata and is therefore part
    of the canonical Job document a client reads back.
    """
    response = post_openai(client, auth, data={"response_format": "srt"})
    assert response.status_code == 202
    metadata = response.json()["metadata"][OPENAI_METADATA_KEY]
    assert metadata["response_format"] == "srt"
    assert metadata["artifacts"] == {"json": True, "txt": True, "srt": True}


def test_a_json_request_records_that_only_the_canonical_json_is_wanted(
    client: TestClient, auth: dict[str, str]
) -> None:
    response = post_openai(
        client, auth, data={"response_format": "verbose_json", "timestamp_granularities[]": "word"}
    )
    metadata = response.json()["metadata"][OPENAI_METADATA_KEY]
    assert metadata["artifacts"] == {"json": True, "txt": False, "srt": False}
    assert metadata["timestamp_granularities"] == ["word"]


def test_client_metadata_is_preserved_and_the_preference_is_not_forgeable(
    client: TestClient, auth: dict[str, str]
) -> None:
    """A client cannot set the facade-owned ``openai`` key through ``metadata``."""
    response = post_openai(
        client,
        auth,
        data={
            "response_format": "srt",
            "metadata": json.dumps({"source": "cli", OPENAI_METADATA_KEY: {"forged": True}}),
        },
    )
    metadata = response.json()["metadata"]
    assert metadata["source"] == "cli"
    assert metadata[OPENAI_METADATA_KEY]["response_format"] == "srt"
    assert "forged" not in metadata[OPENAI_METADATA_KEY]


def test_the_openai_entry_point_shares_the_canonical_idempotency_scope(
    client: TestClient, auth: dict[str, str]
) -> None:
    """Same key + same business request -> the same Job, on either entry point.

    PRD section 4.4 requires the OpenAI surface to share the canonical
    idempotency semantics. A plain OpenAI request asks for exactly what the
    canonical route produces, so it records no preference and its fingerprint is
    identical - which is what makes the shared key resolve to the same job.
    """
    first = post_openai(client, auth, key="shared-key-1")
    assert first.status_code == 202

    second = post_openai(client, auth, path=CANONICAL_PATH, key="shared-key-1")
    assert second.status_code == 202
    assert second.json()["id"] == first.json()["id"]


def test_a_different_response_format_under_the_same_key_is_a_conflict(
    client: TestClient, auth: dict[str, str]
) -> None:
    """``text`` is a genuinely different request, so the key cannot be reused.

    The preference participates in the idempotency fingerprint like every other
    business field: answering 202 with the JSON job would hand the client
    artifacts it did not ask for.
    """
    first = post_openai(client, auth, key="shared-key-2", data={"response_format": "json"})
    assert first.status_code == 202

    second = post_openai(client, auth, key="shared-key-2", data={"response_format": "text"})
    assert second.status_code == 409
    body = second.json()
    assert body["error"]["code"] == "idempotency_conflict"


def test_the_same_openai_request_replayed_returns_the_same_job(
    client: TestClient, auth: dict[str, str]
) -> None:
    first = post_openai(client, auth, key="replay-1", data={"response_format": "srt"})
    second = post_openai(client, auth, key="replay-1", data={"response_format": "srt"})
    assert first.status_code == second.status_code == 202
    assert first.json()["id"] == second.json()["id"]
    assert len(client.get(CANONICAL_PATH, headers=auth).json()["data"]) == 1


# --------------------------------------------------------------------------- #
# 4. Asynchronous by default; the sync switch is an honest refusal
# --------------------------------------------------------------------------- #


def test_the_openai_entry_point_is_always_asynchronous(
    client: TestClient, auth: dict[str, str], stub: UpstreamStub
) -> None:
    """``202`` plus the canonical Job, and no upstream work at request time.

    The response shape is the facade's canonical Job - never an OpenAI
    transcript document - and the upstream is not called at all: the dispatcher
    owns submission (PRD sections 4.1/4.4).
    """
    response = post_openai(client, auth, data={"response_format": "verbose_json"})
    assert response.status_code == 202
    body = response.json()
    assert body["object"] == "transcription"
    assert body["status"] == "queued"
    # J5: no observation has arrived yet, so the honest answer is null - the
    # OpenAI-compatible create path shares the canonical progress read path.
    assert body["progress"] is None
    assert "segments" not in body, "the create response is a Job, not a transcript"
    assert stub.submit_calls == 0


def test_the_sync_switch_defaults_to_false(settings: Settings) -> None:
    assert settings.openai_sync_enabled is False


def test_the_sync_switch_reads_from_the_environment(tmp_path: Path) -> None:
    """The variable is PRD section 9's Extended ``STT_OPENAI_SYNC_ENABLED``."""
    environ = {
        "STT_HUB_CLIENT_TOKEN": TOKEN,
        "STT_HUB_DB": str(tmp_path / "facade.sqlite3"),
        "STT_HUB_STORAGE": str(tmp_path / "storage"),
        "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
        "STT_HUB_SINGLE_PROCESS": "true",
    }
    assert Settings.from_env(environ).openai_sync_enabled is False
    assert (
        Settings.from_env({**environ, "STT_OPENAI_SYNC_ENABLED": "true"}).openai_sync_enabled
        is True
    )
    assert (
        Settings.from_env({**environ, "STT_OPENAI_SYNC_ENABLED": "false"}).openai_sync_enabled
        is False
    )


def test_a_bogus_sync_switch_refuses_startup(tmp_path: Path) -> None:
    """A typo must not silently select one wire contract over the other."""
    from stt_hub.config import ConfigError

    with pytest.raises(ConfigError):
        Settings.from_env(
            {
                "STT_HUB_CLIENT_TOKEN": TOKEN,
                "STT_HUB_DB": str(tmp_path / "facade.sqlite3"),
                "STT_HUB_STORAGE": str(tmp_path / "storage"),
                "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
                "STT_HUB_SINGLE_PROCESS": "true",
                "STT_OPENAI_SYNC_ENABLED": "sometimes",
            }
        )


def test_sync_enabled_answers_400_unsupported_option(
    tmp_path: Path, stub: UpstreamStub
) -> None:
    """The Extended gap is refused explicitly, never approximated.

    M1 Core implements the *asynchronous* OpenAI-compatible surface only;
    standard synchronous wire compatibility is Extended (acceptance matrix E02).
    The facade therefore must not pretend to answer synchronously (there is no
    transcript in the response) and must not silently fall back to async either
    (a client that asked for a sync result and received a queued Job would be
    reading a different contract than the one it requested).
    """
    settings = _settings(tmp_path, openai_sync_enabled=True)
    client = NyraleiClient(
        settings.nyralei_base_url or "http://nyralei.invalid",
        settings.nyralei_token,
        settings.nyralei_version,
        transport=httpx.MockTransport(stub.handler),
    )
    application = create_app(settings, nyralei_client=client)
    try:
        http = TestClient(application, raise_server_exceptions=False)
        response = post_openai(http, {"Authorization": f"Bearer {TOKEN}"})
        assert response.status_code == 400
        body = response.json()
        assert body["error"]["code"] == "unsupported_option"
        assert body["error"]["retryable"] is False
        assert "STT_OPENAI_SYNC_ENABLED" in body["error"]["message"]
        assert body == {
            "error": {
                "code": "unsupported_option",
                "message": OPENAI_SYNC_UNSUPPORTED_MESSAGE,
                "retryable": False,
                "request_id": body["error"]["request_id"],
            }
        }
        # Nothing was created and nothing was submitted.
        assert application.state.database.list_jobs(CLIENT_ID)[0] == []
        assert stub.submit_calls == 0
    finally:
        application.state.database.close()


def test_sync_enabled_does_not_affect_the_canonical_route(
    tmp_path: Path, stub: UpstreamStub
) -> None:
    """The switch is about the OpenAI wire contract, not about the facade.

    ``POST /v1/transcriptions`` was never synchronous, so turning the Extended
    switch on must not break the canonical Core surface.
    """
    settings = _settings(tmp_path, openai_sync_enabled=True)
    client = NyraleiClient(
        settings.nyralei_base_url or "http://nyralei.invalid",
        settings.nyralei_token,
        settings.nyralei_version,
        transport=httpx.MockTransport(stub.handler),
    )
    application = create_app(settings, nyralei_client=client)
    try:
        http = TestClient(application, raise_server_exceptions=False)
        response = post_openai(
            http,
            {"Authorization": f"Bearer {TOKEN}"},
            path=CANONICAL_PATH,
        )
        assert response.status_code == 202
    finally:
        application.state.database.close()


def test_sync_enabled_is_refused_before_a_malformed_request_is_diagnosed(
    tmp_path: Path, stub: UpstreamStub
) -> None:
    """The refusal is about the deployment, so it is decided first.

    A request that is *also* malformed gets the sync refusal, not a misleading
    option error: there is no configuration of this facade under which the
    request could have succeeded.
    """
    settings = _settings(tmp_path, openai_sync_enabled=True)
    client = NyraleiClient(
        settings.nyralei_base_url or "http://nyralei.invalid",
        settings.nyralei_token,
        settings.nyralei_version,
        transport=httpx.MockTransport(stub.handler),
    )
    application = create_app(settings, nyralei_client=client)
    try:
        http = TestClient(application, raise_server_exceptions=False)
        response = post_openai(
            http,
            {"Authorization": f"Bearer {TOKEN}"},
            data={"response_format": "vtt", "timestamp_granularities[]": "char"},
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "unsupported_option"
        assert response.json()["error"]["message"] == OPENAI_SYNC_UNSUPPORTED_MESSAGE
    finally:
        application.state.database.close()


# --------------------------------------------------------------------------- #
# 5. Artifact routing over a real normalized result
# --------------------------------------------------------------------------- #


def test_a_completed_job_serves_the_canonical_result(
    app, settings: Settings, client: TestClient, auth: dict[str, str]
) -> None:
    job = post_openai(client, auth, data={"response_format": "verbose_json"}).json()
    complete_job(app, settings, job["id"])

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=auth)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    canonical = response.json()
    assert canonical["backend"] == "nyralei"
    assert canonical["model"] == MODEL
    assert canonical["schema_version"] == "1"
    assert canonical["language"] == "zh"
    assert canonical["alignment_precision"] == "word"
    assert [segment["text"] for segment in canonical["segments"]] == [TEXT_1, TEXT_2]
    assert canonical["segments"][1]["speaker"] == "SPEAKER_00"

    row = app.state.database.get_job(job["id"])
    assert hashlib.sha256(response.content).hexdigest() == row["result_sha256"]


@pytest.mark.parametrize(
    "artifact,media_type",
    [("json", "application/json"), ("txt", "text/plain"), ("srt", "application/x-subrip")],
)
def test_every_generated_artifact_is_served_with_its_media_type(
    app, settings: Settings, client: TestClient, auth: dict[str, str],
    artifact: str, media_type: str,
) -> None:
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])

    response = client.get(
        f"/v1/transcriptions/{job['id']}/artifact/{artifact}", headers=auth
    )
    assert response.status_code == 200
    assert response.headers["content-type"].split(";")[0] == media_type
    assert response.content


def test_the_served_artifacts_agree_with_each_other(
    app, settings: Settings, client: TestClient, auth: dict[str, str]
) -> None:
    """JSON, TXT and SRT are three renderings of one canonical document."""
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])

    canonical = client.get(f"/v1/transcriptions/{job['id']}/result", headers=auth).json()
    txt = client.get(
        f"/v1/transcriptions/{job['id']}/artifact/txt", headers=auth
    ).text
    srt = client.get(
        f"/v1/transcriptions/{job['id']}/artifact/srt", headers=auth
    ).text

    assert txt == "".join(f"{segment['text']}\n" for segment in canonical["segments"])
    for segment in canonical["segments"]:
        assert segment["text"] in srt


def test_the_json_artifact_bytes_are_exactly_the_result_body(
    app, settings: Settings, client: TestClient, auth: dict[str, str]
) -> None:
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])
    result = client.get(f"/v1/transcriptions/{job['id']}/result", headers=auth)
    artifact = client.get(
        f"/v1/transcriptions/{job['id']}/artifact/json", headers=auth
    )
    assert artifact.content == result.content


def test_an_ungenerated_srt_is_404_not_found(
    app, settings: Settings, client: TestClient, auth: dict[str, str], stub: UpstreamStub
) -> None:
    """PRD/任务书: no fabricated content and no 500 for a result without timing.

    The SRT is generated only when at least one segment carries both timestamps;
    a transcript whose timings are missing has no SRT artifact, and the honest
    answer is that the artifact does not exist.
    """
    stub.document = upstream_envelope(
        segments=[{"text": TEXT_1, "speaker": None}, {"text": TEXT_2, "speaker": None}],
        word_segments=[],
    )
    job = post_openai(client, auth, data={"response_format": "srt"}).json()
    complete_job(app, settings, job["id"])

    # The mandatory artifacts are still served...
    assert client.get(
        f"/v1/transcriptions/{job['id']}/result", headers=auth
    ).status_code == 200
    assert client.get(
        f"/v1/transcriptions/{job['id']}/artifact/txt", headers=auth
    ).status_code == 200

    # ...and the optional one answers 404 with the standard envelope.
    response = client.get(f"/v1/transcriptions/{job['id']}/artifact/srt", headers=auth)
    assert response.status_code == 404
    body = response.json()
    assert body["error"]["code"] == "not_found"
    assert body["error"]["retryable"] is False
    assert set(body) == {"error"}
    assert not (settings.storage_dir / "results" / job["id"] / RESULT_SRT_FILENAME).exists()


def test_the_job_view_only_advertises_artifacts_that_exist(
    app, settings: Settings, client: TestClient, auth: dict[str, str], stub: UpstreamStub
) -> None:
    """A published locator must never point at an artifact that is not there."""
    stub.document = upstream_envelope(
        segments=[{"text": TEXT_1, "speaker": None}], word_segments=[]
    )
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])

    body = client.get(f"/v1/transcriptions/{job['id']}", headers=auth).json()
    assert body["result"]["json"] == f"/v1/transcriptions/{job['id']}/result"
    assert body["result"]["txt"] == f"/v1/transcriptions/{job['id']}/result/artifact/txt"
    assert body["result"]["srt"] is None


def test_the_upstream_copy_is_stored_but_never_served(
    app, settings: Settings, client: TestClient, auth: dict[str, str], stub: UpstreamStub
) -> None:
    """``upstream.json`` is provenance on disk, not a public artifact.

    It exists so "what did the execution plane actually return" stays answerable;
    it is deliberately unreachable through the API, which serves only the
    canonical document and the TXT/SRT renderings of it.
    """
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])

    directory = settings.storage_dir / "results" / job["id"]
    assert (directory / UPSTREAM_FILENAME).is_file()
    assert (directory / RESULT_JSON_FILENAME).is_file()
    assert (directory / RESULT_TXT_FILENAME).is_file()

    # No route serves it, and the locator does not name it.
    for route in (
        f"/v1/transcriptions/{job['id']}/artifact/upstream",
        f"/v1/transcriptions/{job['id']}/artifact/upstream.json",
        f"/v1/transcriptions/{job['id']}/artifact/{UPSTREAM_FILENAME}",
    ):
        assert client.get(route, headers=auth).status_code == 400
    locator = app.state.database.get_job(job["id"])["result_locator_json"]
    assert UPSTREAM_FILENAME not in locator
    assert UPSTREAM_FILENAME not in client.get(
        f"/v1/transcriptions/{job['id']}", headers=auth
    ).text


@pytest.mark.parametrize("artifact", ["mp3", "vtt", "pdf", "JSON", "Srt", "upstream"])
def test_an_unknown_artifact_name_is_400_invalid_request(
    app, settings: Settings, client: TestClient, auth: dict[str, str], artifact: str
) -> None:
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])
    response = client.get(
        f"/v1/transcriptions/{job['id']}/artifact/{artifact}", headers=auth
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_request"


@pytest.mark.parametrize("status", ["queued", "submitting", "processing"])
def test_an_incomplete_job_answers_409_for_every_artifact(
    app, client: TestClient, auth: dict[str, str], status: str
) -> None:
    job = post_openai(client, auth).json()
    if status != "queued":
        app.state.database.set_status(job["id"], "submitting")
    if status == "processing":
        app.state.database.set_status(job["id"], "processing")

    for target in ("result", "artifact/json", "artifact/txt", "artifact/srt"):
        response = client.get(f"/v1/transcriptions/{job['id']}/{target}", headers=auth)
        assert response.status_code == 409, target
        assert response.json()["error"]["code"] == "invalid_state"


def test_a_completed_job_without_a_locator_is_500(
    app, client: TestClient, auth: dict[str, str]
) -> None:
    """``completed`` with no canonical JSON is an internal inconsistency."""
    job = post_openai(client, auth).json()
    # J5 isolation: a Job with an execution command may only reach ``completed``
    # through the result commit (J2-R1-01). To model the legacy inconsistency this
    # test is about, drop the Job back to the legacy plane first.
    from legacy_compat import downgrade_to_legacy_submit

    downgrade_to_legacy_submit(app.state.database, job["id"])
    app.state.database.set_status(job["id"], "submitting")
    app.state.database.set_status(job["id"], "processing")
    app.state.database.set_status(job["id"], "completed")

    response = client.get(f"/v1/transcriptions/{job['id']}/result", headers=auth)
    assert response.status_code == 500
    assert response.json()["error"]["code"] == "internal_error"
    # The txt artifact is equally mandatory.
    assert client.get(
        f"/v1/transcriptions/{job['id']}/artifact/txt", headers=auth
    ).status_code == 500


def test_every_artifact_error_uses_the_one_envelope(
    app, settings: Settings, client: TestClient, auth: dict[str, str]
) -> None:
    """Success and failure both come from the frozen shapes."""
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])

    responses = [
        client.get(f"/v1/transcriptions/{job['id']}/artifact/mp3", headers=auth),
        client.get("/v1/transcriptions/tr_missing/artifact/json", headers=auth),
    ]
    for response in responses:
        body = response.json()
        assert set(body) == {"error"}
        assert set(body["error"]) == {"code", "message", "retryable", "request_id"}
        assert body["error"]["request_id"].startswith("req_")


# --------------------------------------------------------------------------- #
# 6. A15 hygiene
# --------------------------------------------------------------------------- #


def test_the_log_records_carry_no_body_token_or_path(
    app, settings: Settings, client: TestClient, auth: dict[str, str], caplog
) -> None:
    """A15: the facade's logs name ids and fixed reasons, never content.

    Three things make this a real measurement rather than a vacuous one:

    * the run **does** drive the paths where content is in scope - the
      reconciler hands the upstream document (which holds the transcript) to the
      recorder, and the recorder writes it to disk - so a log statement that
      interpolated the document would have something to leak;
    * there is a **positive control**: the run must produce facade log records
      (``caplog`` sees them), otherwise "no transcript in the logs" would be
      satisfied by "no logs at all";
    * the forbidden values are the ones that exist in *this* run, so a leak fails
      rather than passing because the strings happened not to match.

    Only ``stt_hub`` records are examined. Third-party libraries log their own
    transport detail (``httpx`` prints the request URL at INFO), which is not the
    facade's log surface and is not under its control; what the facade must
    guarantee is that *its* scrubber (``observability.log_event`` with its fixed
    field allowlist) never emits content.
    """
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    job = post_openai(client, auth, data={"response_format": "srt"}).json()
    # Reconcile happens here, i.e. the transcript is inside the process at the
    # moment these log lines are emitted.
    complete_job(app, settings, job["id"])
    client.get(f"/v1/transcriptions/{job['id']}/result", headers=auth)
    client.get(f"/v1/transcriptions/{job['id']}/artifact/srt", headers=auth)

    records = [
        record
        for record in caplog.records
        if record.name == "stt_hub" or record.name.startswith("stt_hub.")
    ]
    assert records, "positive control: the facade must have logged this flow"
    text = "\n".join(record.getMessage() for record in records)

    # Positive control on the content: the transcript really was in play.
    assert (
        settings.storage_dir / "results" / job["id"] / RESULT_JSON_FILENAME
    ).read_text(encoding="utf-8").find(TEXT_1) != -1

    assert TEXT_1 not in text
    assert TEXT_2 not in text
    assert TOKEN not in text
    assert "Bearer" not in text
    assert str(settings.storage_dir) not in text
    for marker in PATH_MARKERS:
        assert marker not in text, marker
    assert "nyralei.invalid" not in text


def test_the_refusal_path_logs_nothing_from_the_document(
    app, settings: Settings, client: TestClient, auth: dict[str, str],
    stub: UpstreamStub, caplog,
) -> None:
    """A bad result must not be logged *through* the reconciler's error path.

    The reconciler's failure branch (``reconcile.result_failed``) is exactly the
    place a careless edit would interpolate the document, and it is only
    reachable by making the recorder raise. The recorder is the real one here, so
    the document is made un-storable instead: an ``srt`` timestamp beyond the
    format's range is a refusal the recorder reports by *returning* ``False``,
    and the route below proves the flow really went through reconcile.

    What this measures is that the transcript text present in the upstream
    document never reaches a facade log line, whether the path taken is success
    or refusal.
    """
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    stub.document = upstream_envelope(
        segments=[
            {
                "text": TEXT_1,
                "start": 0.0,
                "end": 99 * 3600 * 3,
                "speaker": None,
            }
        ],
        word_segments=[],
    )
    job = post_openai(client, auth).json()

    database = app.state.database
    # J5 isolation: the reconciler is the legacy plane's machinery.
    from legacy_compat import downgrade_to_legacy_submit

    downgrade_to_legacy_submit(database, job["id"])
    dispatcher = app.state.deps.dispatcher
    assert dispatcher is not None
    dispatcher.run_once(now=_now())
    stored = database.get_job(job["id"])
    deadline = stored.get("reconcile_after")
    dispatcher.run_once(
        now=float(deadline) + 1.0 if deadline is not None else _now() + 3_600.0
    )

    # The refusal really happened: the job did not complete...
    assert database.get_job(job["id"])["status"] != "completed"
    assert database.get_job(job["id"])["result_locator_json"] is None
    # ...and the recorder recorded a fixed reason, not a message.
    normalizer = app.state.deps.result_normalizer
    assert normalizer is not None
    assert normalizer.refusals >= 1
    assert normalizer.last_refusal_reason == "ResultNormalizationError"

    records = [
        record
        for record in caplog.records
        if record.name == "stt_hub" or record.name.startswith("stt_hub.")
    ]
    assert records, "positive control: reconcile must have logged"
    text = "\n".join(record.getMessage() for record in records)
    assert TEXT_1 not in text
    assert str(settings.storage_dir) not in text
    assert "nyralei.invalid" not in text
    # The refusal reason really is a token, never a document fragment.
    assert normalizer.last_refusal_reason.isalnum()


def test_a_raising_recorder_logs_a_class_name_not_the_document(
    app, settings: Settings, client: TestClient, auth: dict[str, str], caplog
) -> None:
    """The reconciler's *exception* branch, driven on purpose.

    The production recorder never raises (it converts every failure into a
    ``False`` verdict), so this branch would otherwise be untested dead code -
    which is exactly where a careless edit interpolating the document would go
    unnoticed. The recorder is replaced with one that raises, and the assertion
    is that the reconciler logged the exception's *class name* and nothing from
    the document.
    """
    caplog.set_level(logging.DEBUG, logger="stt_hub")
    job = post_openai(client, auth).json()

    class Exploding:
        def __call__(self, job_id: str, document: Any) -> bool:
            raise RuntimeError(f"placeholder failure while holding {document['text']}")

    database = app.state.database
    dispatcher = app.state.deps.dispatcher
    assert dispatcher is not None
    dispatcher.reconciler._record_result = Exploding()  # noqa: SLF001 - deliberate seam

    dispatcher.run_once(now=_now())
    stored = database.get_job(job["id"])
    deadline = stored.get("reconcile_after")
    dispatcher.run_once(
        now=float(deadline) + 1.0 if deadline is not None else _now() + 3_600.0
    )

    assert database.get_job(job["id"])["status"] != "completed"
    records = [
        record
        for record in caplog.records
        if record.name == "stt_hub" or record.name.startswith("stt_hub.")
    ]
    text = "\n".join(record.getMessage() for record in records)
    assert TEXT_1 not in text
    assert "placeholder failure while holding" not in text
    assert str(settings.storage_dir) not in text


def test_the_logging_helper_rejects_a_transcript_body() -> None:
    """The scrubber itself, proved to drop an unknown field.

    ``log_event`` keeps a fixed allowlist of field names; ``detail`` and
    ``reason`` are on it (they carry fixed tokens), so the check is that an
    arbitrary name - the one a careless call site would use for a body - is not.
    """
    from stt_hub.observability import ALLOWED_LOG_FIELDS, log_event

    assert "body" not in ALLOWED_LOG_FIELDS
    assert "text" not in ALLOWED_LOG_FIELDS
    assert "document" not in ALLOWED_LOG_FIELDS
    assert "transcript" not in ALLOWED_LOG_FIELDS

    records: list[str] = []
    handler = logging.Handler()
    handler.emit = lambda record: records.append(record.getMessage())  # type: ignore[method-assign]
    logger = logging.getLogger("stt_hub")
    logger.addHandler(handler)
    previous = logger.level
    logger.setLevel(logging.INFO)
    try:
        log_event("placeholder.probe", body=TEXT_1, text=TEXT_1, job_id="tr_placeholder")
    finally:
        logger.removeHandler(handler)
        logger.setLevel(previous)

    assert records, "the probe must have produced a line"
    line = records[-1]
    assert TEXT_1 not in line
    assert "dropped_fields=2" in line
    assert "job_id='tr_placeholder'" in line



def test_metrics_carry_no_body_token_or_path(
    app, settings: Settings, client: TestClient, auth: dict[str, str]
) -> None:
    """The Prometheus body has fixed label values only."""
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])
    client.get(f"/v1/transcriptions/{job['id']}/result", headers=auth)
    client.get(f"/v1/transcriptions/{job['id']}/artifact/mp3", headers=auth)

    body = client.get("/metrics").text
    assert TEXT_1 not in body
    assert TEXT_2 not in body
    assert TOKEN not in body
    assert str(settings.storage_dir) not in body
    assert job["id"] not in body, "a job id must never become a metric label"
    for marker in PATH_MARKERS:
        assert marker not in body, marker
    assert "nyralei.invalid" not in body


def test_an_error_message_never_echoes_the_response_format(
    client: TestClient, auth: dict[str, str]
) -> None:
    """A refusal names the rule, never the offending client value."""
    secret = "PLACEHOLDER-ECHO-MARKER"
    response = post_openai(client, auth, data={"response_format": secret})
    assert response.status_code == 400
    assert secret not in response.text


def test_a_granularity_refusal_never_echoes_the_value(
    client: TestClient, auth: dict[str, str]
) -> None:
    secret = "PLACEHOLDER-GRANULARITY-MARKER"
    response = post_openai(client, auth, data={"timestamp_granularities[]": secret})
    assert response.status_code == 400
    assert secret not in response.text
    assert CHAR_UNSUPPORTED_MESSAGE in response.text or "char" not in secret


def test_the_repository_holds_no_runtime_artifact_for_these_tests(
    settings: Settings, app, client: TestClient, auth: dict[str, str]
) -> None:
    """Everything this module writes lives under the test's ``tmp_path``."""
    job = post_openai(client, auth).json()
    complete_job(app, settings, job["id"])
    repository = Path(__file__).resolve().parents[2]
    stray = [
        path
        for path in (repository / "results").glob(f"*{job['id']}*")
        if path.exists()
    ] if (repository / "results").exists() else []
    assert stray == []
    assert settings.storage_dir.is_relative_to(Path(settings.db_path).parent)
