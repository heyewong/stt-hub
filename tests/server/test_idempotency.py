"""Key validation, request fingerprints and end-to-end idempotency (WP2 part 2).

Three layers are covered:

1. **Pure functions** - ``validate_idempotency_key`` boundaries and
   ``request_fingerprint`` stability/sensitivity (no I/O at all).
2. **HTTP semantics** - ``POST /v1/transcriptions`` replay, conflict, missing
   key, cross-client isolation, and replay after a facade restart (a second
   ``create_app`` over the same database *and* the same storage root).
3. **Concurrency** - several threads submit the same ``(client, key)`` at once
   and the store's ``jobs_idem`` unique index must produce exactly one job, one
   outbox row and one input file.

No network, no real audio, no third-party service: payloads are short invented
byte strings and every test gets its own ``tmp_path``.
"""

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from stt_hub.config import Settings
from stt_hub.idempotency import (
    IDEMPOTENCY_KEY_MAX_CHARS,
    request_fingerprint,
    upload_source_identity,
    validate_idempotency_key,
)
from stt_hub.server import auth as auth_module
from stt_hub.server.app import create_app
from legacy_compat import downgrade_to_legacy_submit

TOKEN_ALPHA = "placeholder-token-alpha"
TOKEN_BETA = "placeholder-token-beta"
CLIENT_ALPHA = "client-alpha"
CLIENT_BETA = "client-beta"
AUDIO = b"RIFF-placeholder-audio-bytes"


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #


def _settings(tmp_path: Path, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "client_token": TOKEN_ALPHA,
        "client_id": CLIENT_ALPHA,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return _settings(tmp_path)


@pytest.fixture()
def app(settings: Settings):
    application = create_app(settings)
    yield application
    application.state.database.close()


@pytest.fixture()
def client(app) -> TestClient:
    return TestClient(app, raise_server_exceptions=False)


@pytest.fixture()
def alpha() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN_ALPHA}"}


@pytest.fixture()
def beta(app) -> dict[str, str]:
    app.state.database.ensure_client(CLIENT_BETA, auth_module.hash_token(TOKEN_BETA))
    return {"Authorization": f"Bearer {TOKEN_BETA}"}


def _submit(
    client: TestClient,
    headers: dict[str, str],
    *,
    key: str | None = None,
    payload: bytes = AUDIO,
    filename: str = "sample.wav",
    data: dict[str, str] | None = None,
):
    request_headers = dict(headers)
    if key is not None:
        request_headers["Idempotency-Key"] = key
    return client.post(
        "/v1/transcriptions",
        headers=request_headers,
        files={"file": (filename, payload, "audio/wav")},
        data=data or {},
    )


def _input_files(settings: Settings) -> list[Path]:
    inputs = settings.storage_dir / "inputs"
    return sorted(path for path in inputs.rglob("*") if path.is_file())


def _stored_jobs(app) -> list[dict]:
    rows, _cursor = app.state.database.list_jobs(CLIENT_ALPHA, limit=100)
    return rows


# --------------------------------------------------------------------------- #
# Key validation
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "key",
    [
        "a",  # minimum: one character
        "k" * IDEMPOTENCY_KEY_MAX_CHARS,  # maximum: 200 characters
        "12345678-1234-1234-1234-123456789012",  # UUID shape
        "idem.key_with-mixed:chars~!@#$%^&*()",
        "a" * 199,
    ],
)
def test_valid_idempotency_keys_are_returned_unchanged(key: str) -> None:
    assert validate_idempotency_key(key) == key


@pytest.mark.parametrize(
    "key",
    [
        "",  # zero characters
        "k" * (IDEMPOTENCY_KEY_MAX_CHARS + 1),  # 201 characters
        "key with space",  # interior space
        " leading",
        "trailing ",
        "tab\tkey",
        "newline\nkey",
        "carriage\rkey",
        "nul\x00key",
        "escape\x1bkey",
        "delete\x7fkey",
        "caf\u00e9",
        "\u4e2d\u6587-key",
        "\u00e9",
    ],
)
def test_invalid_idempotency_keys_are_rejected(key: str) -> None:
    with pytest.raises(ValueError):
        validate_idempotency_key(key)


@pytest.mark.parametrize("key", [None, 1, b"bytes", ["a"], {"k": "v"}])
def test_non_string_keys_are_rejected(key: object) -> None:
    with pytest.raises(ValueError):
        validate_idempotency_key(key)


def test_key_boundary_lengths_are_exact() -> None:
    """199/200 pass, 201 fails: the boundary is inclusive at 200."""
    for length, ok in ((1, True), (199, True), (200, True), (201, False)):
        key = "k" * length
        if ok:
            assert validate_idempotency_key(key) == key
        else:
            with pytest.raises(ValueError):
                validate_idempotency_key(key)


def test_every_printable_ascii_character_is_accepted() -> None:
    printable = "".join(chr(code) for code in range(0x21, 0x7F))
    assert validate_idempotency_key(printable) == printable


def test_key_error_message_never_quotes_the_key() -> None:
    secret = "PRIVATE-KEY-MATERIAL\n"
    with pytest.raises(ValueError) as excinfo:
        validate_idempotency_key(secret)
    assert "PRIVATE-KEY-MATERIAL" not in str(excinfo.value)


# --------------------------------------------------------------------------- #
# Fingerprints
# --------------------------------------------------------------------------- #


def _fingerprint(**overrides: object) -> str:
    values: dict[str, object] = {
        "source_type": "upload",
        "source_identity": upload_source_identity(
            filename="sample.wav", size_bytes=len(AUDIO), sha256="a" * 64
        ),
        "model": "whisperx-large-v3",
        "language": "zh",
        "diarize": True,
        "min_speakers": 1,
        "max_speakers": 10,
        "metadata": {"source": "cli", "tags": ["a", "b"]},
    }
    values.update(overrides)
    return request_fingerprint(**values)  # type: ignore[arg-type]


def test_fingerprint_is_a_sha256_hex_digest() -> None:
    digest = _fingerprint()
    assert len(digest) == 64
    assert digest == digest.lower()
    assert all(char in "0123456789abcdef" for char in digest)


def test_fingerprint_is_stable_for_the_same_business_request() -> None:
    assert _fingerprint() == _fingerprint()


def test_fingerprint_ignores_mapping_and_key_order() -> None:
    """Dict insertion order and key order can never change the fingerprint."""
    first = request_fingerprint(
        source_type="upload",
        source_identity={"filename": "s.wav", "size_bytes": 4, "sha256": "b" * 64},
        model="m",
        language="en",
        diarize=False,
        min_speakers=None,
        max_speakers=None,
        metadata={"b": 2, "a": 1},
    )
    second = request_fingerprint(
        source_type="upload",
        source_identity={"sha256": "b" * 64, "size_bytes": 4, "filename": "s.wav"},
        model="m",
        language="en",
        diarize=False,
        min_speakers=None,
        max_speakers=None,
        metadata={"a": 1, "b": 2},
    )
    assert first == second


@pytest.mark.parametrize(
    "field,value",
    [
        ("source_type", "url"),
        ("model", "whisperx-small"),
        ("language", "en"),
        ("language", None),
        ("diarize", False),
        ("min_speakers", 2),
        ("max_speakers", 3),
        ("metadata", {"source": "cli", "tags": ["a", "c"]}),
        ("metadata", {}),
        (
            "source_identity",
            {"filename": "other.wav", "size_bytes": len(AUDIO), "sha256": "a" * 64},
        ),
        (
            "source_identity",
            {"filename": "sample.wav", "size_bytes": len(AUDIO) + 1, "sha256": "a" * 64},
        ),
        (
            "source_identity",
            {"filename": "sample.wav", "size_bytes": len(AUDIO), "sha256": "b" * 64},
        ),
    ],
)
def test_every_business_field_change_changes_the_fingerprint(
    field: str, value: object
) -> None:
    assert _fingerprint(**{field: value}) != _fingerprint()


def test_diarize_is_normalised_to_a_boolean() -> None:
    """``1``/``True`` must not produce two different fingerprints."""
    assert _fingerprint(diarize=True) == _fingerprint(diarize=1)


def test_fingerprint_input_mapping_is_not_mutated() -> None:
    metadata = {"source": "cli"}
    identity = upload_source_identity(filename="s.wav", size_bytes=1, sha256="c" * 64)
    before_metadata = dict(metadata)
    before_identity = dict(identity)
    request_fingerprint(
        source_type="upload",
        source_identity=identity,
        model="m",
        language=None,
        diarize=False,
        min_speakers=None,
        max_speakers=None,
        metadata=metadata,
    )
    assert metadata == before_metadata
    assert identity == before_identity


# --------------------------------------------------------------------------- #
# HTTP: replay, conflict, no key, cross-client
# --------------------------------------------------------------------------- #


def test_same_key_same_request_returns_the_same_job(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    first = _submit(client, alpha, key="key-1")
    second = _submit(client, alpha, key="key-1")

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["id"] == second.json()["id"]
    assert first.json() == second.json()
    assert len(_stored_jobs(app)) == 1
    assert len(app.state.database.list_outbox()) == 1
    assert len(_input_files(settings)) == 1


def test_replay_does_not_create_a_second_input_file(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    _submit(client, alpha, key="key-1")
    before = _input_files(settings)
    for _ in range(3):
        assert _submit(client, alpha, key="key-1").status_code == 202
    assert _input_files(settings) == before


def test_same_key_different_content_is_409_and_leaves_no_trace(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    first = _submit(client, alpha, key="key-1", payload=AUDIO)
    conflict = _submit(client, alpha, key="key-1", payload=AUDIO + b"different")

    assert first.status_code == 202
    assert conflict.status_code == 409
    body = conflict.json()
    assert body["error"]["code"] == "idempotency_conflict"
    assert body["error"]["retryable"] is False

    jobs = _stored_jobs(app)
    assert len(jobs) == 1
    assert jobs[0]["id"] == first.json()["id"]
    assert len(app.state.database.list_outbox()) == 1
    assert len(_input_files(settings)) == 1
    assert (settings.storage_dir / "tmp").exists()
    assert list((settings.storage_dir / "tmp").iterdir()) == []


@pytest.mark.parametrize(
    "changed",
    [
        {"model": "whisperx-small"},
        {"language": "en"},
        {"diarize": "true"},
        {"min_speakers": "2"},
        {"metadata": json.dumps({"source": "other"})},
    ],
)
def test_same_key_with_a_different_option_is_409(
    app,
    client: TestClient,
    settings: Settings,
    alpha: dict[str, str],
    changed: dict[str, str],
) -> None:
    assert _submit(client, alpha, key="key-1").status_code == 202
    conflict = _submit(client, alpha, key="key-1", data=changed)
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_conflict"
    assert len(_stored_jobs(app)) == 1
    assert len(_input_files(settings)) == 1


def test_same_key_with_the_same_options_is_a_replay(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    first = _submit(client, alpha, key="key-1", data={"language": "zh", "diarize": "true"})
    second = _submit(client, alpha, key="key-1", data={"language": "zh", "diarize": "true"})
    assert first.json()["id"] == second.json()["id"]
    assert len(_stored_jobs(app)) == 1


def test_key_comparison_is_byte_exact(app, client: TestClient, alpha: dict[str, str]) -> None:
    """A key that differs by one character is a different key."""
    first = _submit(client, alpha, key="key-1")
    second = _submit(client, alpha, key="key-2")
    assert first.json()["id"] != second.json()["id"]
    assert len(_stored_jobs(app)) == 2


def test_without_a_key_every_request_creates_a_new_job(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """No key means no deduplication guarantee (PRD section 5)."""
    first = _submit(client, alpha)
    second = _submit(client, alpha)
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["id"] != second.json()["id"]
    assert len(_stored_jobs(app)) == 2
    assert len(app.state.database.list_outbox()) == 2
    assert len(_input_files(settings)) == 2


def test_the_same_key_from_another_client_is_a_different_job(
    app, client: TestClient, settings: Settings, alpha: dict[str, str], beta: dict[str, str]
) -> None:
    """The idempotency scope is ``(client_id, key)``, not ``key`` alone."""
    first = _submit(client, alpha, key="shared-key")
    second = _submit(client, beta, key="shared-key")

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["id"] != second.json()["id"]
    assert len(app.state.database.list_outbox()) == 2
    assert len(_input_files(settings)) == 2
    # Each client only sees its own job.
    alpha_jobs, _ = app.state.database.list_jobs(CLIENT_ALPHA)
    beta_jobs, _ = app.state.database.list_jobs(CLIENT_BETA)
    assert len(alpha_jobs) == 1
    assert len(beta_jobs) == 1


def test_openai_entry_point_shares_the_same_idempotency_scope(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """Both create routes use one intake, so one key means one job."""
    first = _submit(client, alpha, key="key-1")
    second = client.post(
        "/v1/audio/transcriptions",
        headers={**alpha, "Idempotency-Key": "key-1"},
        files={"file": ("sample.wav", AUDIO, "audio/wav")},
    )
    assert second.status_code == 202
    assert second.json()["id"] == first.json()["id"]
    assert len(_stored_jobs(app)) == 1
    assert len(_input_files(settings)) == 1


def test_replay_after_completion_returns_the_same_job(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    """A finished job is still the answer for its key (PRD section 5)."""
    created = _submit(client, alpha, key="key-1")
    job_id = created.json()["id"]

    database = app.state.database
    # J5 isolation: a direct walk to ``completed`` is the legacy shape; the point
    # here is the idempotency replay, which must still return the same Job after
    # it is terminal.
    downgrade_to_legacy_submit(database, job_id)
    database.set_status(job_id, "submitting")
    database.set_status(job_id, "processing")
    database.set_status(job_id, "completed")

    replay = _submit(client, alpha, key="key-1")
    assert replay.status_code == 202
    assert replay.json()["id"] == job_id
    assert replay.json()["status"] == "completed"
    assert len(_stored_jobs(app)) == 1


def test_replay_after_a_failure_returns_the_same_failed_job(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    created = _submit(client, alpha, key="key-1")
    job_id = created.json()["id"]
    database = app.state.database
    database.set_status(job_id, "submitting")
    database.set_status(
        job_id, "failed", error_json=json.dumps({"code": "upstream_failed", "message": "x"})
    )

    replay = _submit(client, alpha, key="key-1")
    assert replay.json()["id"] == job_id
    assert replay.json()["status"] == "failed"
    assert len(_stored_jobs(app)) == 1


# --------------------------------------------------------------------------- #
# Facade restart
# --------------------------------------------------------------------------- #


def test_replay_after_a_facade_restart_returns_the_same_job(
    settings: Settings, alpha: dict[str, str]
) -> None:
    """A second application over the same DB *and* storage replays the job."""
    first_app = create_app(settings)
    try:
        first_client = TestClient(first_app, raise_server_exceptions=False)
        created = _submit(first_client, alpha, key="restart-key")
        assert created.status_code == 202
    finally:
        first_app.state.database.close()

    restarted = create_app(settings)
    try:
        client = TestClient(restarted, raise_server_exceptions=False)
        replay = _submit(client, alpha, key="restart-key")
        assert replay.status_code == 202
        assert replay.json()["id"] == created.json()["id"]
        assert replay.json() == created.json()

        jobs, _cursor = restarted.state.database.list_jobs(CLIENT_ALPHA)
        assert len(jobs) == 1
        assert len(restarted.state.database.list_outbox()) == 1
        assert len(_input_files(settings)) == 1
    finally:
        restarted.state.database.close()


def test_conflict_is_still_a_conflict_after_a_restart(
    settings: Settings, alpha: dict[str, str]
) -> None:
    first_app = create_app(settings)
    try:
        first_client = TestClient(first_app, raise_server_exceptions=False)
        _submit(first_client, alpha, key="restart-key", payload=AUDIO)
    finally:
        first_app.state.database.close()

    restarted = create_app(settings)
    try:
        client = TestClient(restarted, raise_server_exceptions=False)
        conflict = _submit(client, alpha, key="restart-key", payload=AUDIO + b"x")
        assert conflict.status_code == 409
        assert conflict.json()["error"]["code"] == "idempotency_conflict"
        assert len(_input_files(settings)) == 1
    finally:
        restarted.state.database.close()


def test_the_stored_fingerprint_matches_the_module_level_function(
    app, client: TestClient, alpha: dict[str, str]
) -> None:
    created = _submit(
        client, alpha, key="key-1", data={"language": "zh", "diarize": "true"}
    )
    row = app.state.database.get_job(created.json()["id"])
    expected = request_fingerprint(
        source_type="upload",
        source_identity=upload_source_identity(
            filename="sample.wav", size_bytes=len(AUDIO), sha256=row["input_sha256"]
        ),
        model="whisperx-large-v3",
        language="zh",
        diarize=True,
        min_speakers=None,
        max_speakers=None,
        metadata={},
    )
    assert row["request_fingerprint"] == expected
    assert row["idempotency_key"] == "key-1"


def test_fingerprint_is_never_returned_to_the_client(
    client: TestClient, alpha: dict[str, str]
) -> None:
    created = _submit(client, alpha, key="key-1")
    row = created.json()
    serialized = json.dumps(row)
    assert "request_fingerprint" not in serialized
    assert "fingerprint" not in serialized


# --------------------------------------------------------------------------- #
# Concurrency
# --------------------------------------------------------------------------- #


def test_concurrent_submissions_with_one_key_create_exactly_one_job(
    app, settings: Settings, alpha: dict[str, str]
) -> None:
    """N threads, one key: one job row, one outbox row, one input file."""
    threads = 8
    barrier = threading.Barrier(threads)
    results: list[tuple[int, str]] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def submit() -> None:
        # A TestClient portal per thread: each request must be a real,
        # independent HTTP exchange for the race to be meaningful.
        thread_client = TestClient(app, raise_server_exceptions=False)
        try:
            barrier.wait(timeout=10)
            response = _submit(thread_client, alpha, key="race-key")
            entry = (response.status_code, str(response.json().get("id")))
        except BaseException as exc:  # pragma: no cover - failure diagnostics
            with lock:
                errors.append(exc)
            return
        with lock:
            results.append(entry)

    workers = [threading.Thread(target=submit) for _ in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=30)

    assert errors == []
    assert len(results) == threads
    assert {status for status, _ in results} == {202}
    assert len({job_id for _, job_id in results}) == 1

    job_id = results[0][1]
    rows, _cursor = app.state.database.list_jobs(CLIENT_ALPHA, limit=100)
    assert [row["id"] for row in rows] == [job_id]

    outbox_rows = app.state.database.list_outbox()
    assert len(outbox_rows) == 1
    assert outbox_rows[0]["job_id"] == job_id
    # J5 cutover: the one publish intent is a command.
    assert outbox_rows[0]["kind"] == "command"
    assert outbox_rows[0]["status"] == "pending"

    assert _input_files(settings) == [settings.storage_dir / f"inputs/{job_id}/source.wav"]
    assert list((settings.storage_dir / "tmp").iterdir()) == []


def test_concurrent_submissions_with_conflicting_content_produce_one_winner(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """One winner, N-1 conflicts, still exactly one job and one input file."""
    threads = 6
    barrier = threading.Barrier(threads)
    statuses: list[int] = []
    lock = threading.Lock()

    def submit(index: int) -> None:
        thread_client = TestClient(app, raise_server_exceptions=False)
        barrier.wait(timeout=10)
        response = _submit(
            thread_client, alpha, key="conflict-race", payload=AUDIO + bytes([index])
        )
        with lock:
            statuses.append(response.status_code)

    workers = [threading.Thread(target=submit, args=(index,)) for index in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=30)

    assert statuses.count(202) == 1
    assert statuses.count(409) == threads - 1
    assert len(_stored_jobs(app)) == 1
    assert len(app.state.database.list_outbox()) == 1
    assert len(_input_files(settings)) == 1
    assert list((settings.storage_dir / "tmp").iterdir()) == []


def test_concurrent_submissions_without_a_key_create_one_job_each(
    app, settings: Settings, alpha: dict[str, str]
) -> None:
    threads = 5
    barrier = threading.Barrier(threads)
    job_ids: list[str] = []
    lock = threading.Lock()

    def submit() -> None:
        thread_client = TestClient(app, raise_server_exceptions=False)
        barrier.wait(timeout=10)
        response = _submit(thread_client, alpha)
        with lock:
            job_ids.append(response.json()["id"])

    workers = [threading.Thread(target=submit) for _ in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=30)

    assert len(set(job_ids)) == threads
    assert len(_input_files(settings)) == threads


# --------------------------------------------------------------------------- #
# Validation failures leave nothing behind
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "key",
    ["", "has space", "tab\tkey", "k" * 201, "\x7f"],
)
def test_illegal_key_is_400_and_writes_nothing(
    app, client: TestClient, settings: Settings, alpha: dict[str, str], key: str
) -> None:
    response = _submit(client, alpha, key=key)
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_request"
    assert _stored_jobs(app) == []
    assert app.state.database.list_outbox() == []
    assert _input_files(settings) == []
    tmp_dir = settings.storage_dir / "tmp"
    assert not tmp_dir.exists() or list(tmp_dir.iterdir()) == []


def test_non_ascii_key_is_rejected_by_the_module_contract() -> None:
    """A non-ASCII key cannot even be framed as an HTTP header value.

    ``httpx`` refuses to encode it, so the HTTP-level case is unreachable from a
    well-formed client. The rule still has to hold at the module boundary
    because the intake function is a public entry point for callers that do not
    go through a socket - and because a server that decoded a latin-1 header
    would otherwise accept a key whose bytes differ per client.
    """
    for key in ("caf\u00e9", "\u4e2d\u6587", "\u00e9"):
        with pytest.raises(ValueError):
            validate_idempotency_key(key)


def test_a_key_that_is_only_whitespace_is_rejected(
    client: TestClient, alpha: dict[str, str]
) -> None:
    response = _submit(client, alpha, key="   ")
    assert response.status_code == 400


def test_key_from_the_form_body_is_not_accepted(
    app, client: TestClient, settings: Settings, alpha: dict[str, str]
) -> None:
    """The key is a header: a form field of the same name is ignored."""
    body = {"Idempotency-Key": "form-key"}
    first = _submit(client, alpha, data=body)
    second = _submit(client, alpha, data=body)
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["id"] != second.json()["id"]
    assert _stored_jobs(app)[0]["idempotency_key"] is None
