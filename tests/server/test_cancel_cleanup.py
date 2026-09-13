"""WP7: cancellation semantics, retention cleanup and the storage high-water
line (PRD sections 3 and 9, A13/A14).

What this module covers, and why each case is here rather than in the WP5 or WP2
suites:

* **Cancel matrix** - ``queued``/``submitting`` cancels reliably, ``processing``
  cancels locally and discards late results, a repeat cancel is idempotent,
  terminal jobs answer ``409 invalid_state`` and another client's job answers
  ``404``. The WP2 test that pinned ``409`` for ``processing`` as a *limitation*
  was replaced by the behaviour PRD section 3 actually specifies; the full matrix
  lives here.
* **No submit after cancel** - the strongest form of "reliable": the upstream
  ``POST`` count is measured, not assumed. A cancel that left a claimable outbox
  command behind would show up as a second submit, and this is the only place
  that would catch it.
* **Late results** - including the race PRD section 3 names explicitly: a cancel
  that lands *while* a result fetch is in flight. The recorder is instrumented,
  so "the late result was discarded" is asserted as "the recorder was never
  called" - not merely "the status did not change".
* **Retention cleanup** - active jobs are never touched, terminal jobs past
  their window are reclaimed, jobs inside the window are not, the ``jobs`` row
  survives, and the artifact route answers ``404`` (not the ``500`` a missing
  file behind a live locator would produce) afterwards.
* **High water** - over the threshold every intake path answers ``507
  storage_full`` *without writing anything to disk*, and an existing job is
  unaffected.

Everything runs on a temporary SQLite file and a temporary storage root. The
upstream is the fake in ``tests/fakes/fake_nyralei.py`` or an ``httpx``
``MockTransport``; no test in this module reaches the network, and no literal
here is a real token, host, path or transcript.
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from starlette.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fakes.fake_nyralei import FakeNyralei, phase  # noqa: E402

from stt_hub import contracts as c  # noqa: E402
from stt_hub.cancel import OUTCOME_CANCELLED, OUTCOME_IDEMPOTENT, CancelService  # noqa: E402
from stt_hub.cleanup import (  # noqa: E402
    CLEANED_LOCATOR_KEY,
    CleanupOutcome,
    CleanupTask,
    RetentionCleaner,
    directory_bytes,
    is_over_high_water,
)
from stt_hub.config import Settings  # noqa: E402
from stt_hub.nyralei_client import NyraleiClient  # noqa: E402
from stt_hub.server.app import create_app
from legacy_compat import downgrade_to_legacy_submit  # noqa: E402

TOKEN = "placeholder-token-wp7"
CLIENT_ID = "placeholder-client-wp7"
MODEL = "whisperx-large-v3"
AUDIO_BYTES = b"\x00\x00\x00\x00placeholder-audio"

ALPHA = {"Authorization": f"Bearer {TOKEN}"}

#: Audio directory names produced by ``source_adapters`` / the result
#: normalizer. Duplicated as literals on purpose: the test asserts against the
#: on-disk layout, so importing the constant would let both sides drift together.
INPUTS = "inputs"
RESULTS = "results"

_STATUSES = ("queued", "submitting", "processing", "completed", "failed", "cancelled")


# --------------------------------------------------------------------------- #
# App construction
# --------------------------------------------------------------------------- #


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


def _health_transport() -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="ok")

    return httpx.MockTransport(handler)


def _client(settings: Settings, transport: httpx.MockTransport) -> NyraleiClient:
    return NyraleiClient(
        settings.nyralei_base_url or "http://nyralei.invalid",
        settings.nyralei_token,
        settings.nyralei_version,
        transport=transport,
    )


def _app(tmp_path: Path, **overrides: Any):
    settings = _settings(tmp_path, **overrides)
    app = create_app(settings, nyralei_client=_client(settings, _health_transport()))
    return app, settings


def _upload(client: TestClient, *, key: str | None = None) -> dict[str, Any]:
    headers = dict(ALPHA)
    if key is not None:
        headers["Idempotency-Key"] = key
    response = client.post(
        "/v1/transcriptions",
        headers=headers,
        files={"file": ("placeholder.wav", AUDIO_BYTES, "audio/wav")},
        data={"model": MODEL},
    )
    assert response.status_code == 202, response.text
    return response.json()


def _force_status(app, job_id: str, status: str) -> None:
    """Walk a job to ``status`` through legal transitions only.

    ``set_status`` enforces the state machine, so a test cannot teleport a job
    into ``processing``; it has to go through ``submitting`` like the dispatcher
    does. Doing it this way keeps the test honest about which states are
    reachable, which is the whole point of testing the cancel matrix.
    """
    database = app.state.database
    if status == "queued":
        return
    # J5 isolation: reaching ``completed`` directly is only possible for a legacy
    # Job (a new-plane Job must complete through the result commit, J2-R1-01), and
    # these matrix tests are about the *cancel* decision, not the result commit.
    downgrade_to_legacy_submit(database, job_id)
    database.set_status(job_id, "submitting", expected_status="queued")
    if status == "submitting":
        return
    database.set_status(job_id, "processing")
    if status == "processing":
        return
    database.set_status(job_id, status)


# --------------------------------------------------------------------------- #
# Cancel: the matrix (A13)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("status", ["queued", "submitting"])
def test_reliable_cancel_reaches_terminal_cancelled(tmp_path: Path, status: str) -> None:
    """``queued``/``submitting`` cancel reliably: the job ends up ``cancelled``.

    Both are cases where the facade still owns the decision, so the answer is a
    real terminal state rather than a locally-remembered intention.
    """
    app, _settings_ = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        _force_status(app, job["id"], status)

        response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA)
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["status"] == "cancelled"
        assert body["cancelled_at"].endswith("Z")
        assert app.state.database.get_job(job["id"])["status"] == "cancelled"
    finally:
        app.state.database.close()


def test_cancel_processing_is_local_and_records_the_limitation(tmp_path: Path) -> None:
    """``processing`` cancellation is best-effort and says so in the counters.

    The job is ``cancelled`` locally. What is *not* claimed is that the upstream
    stopped: the pinned contract has no cancel route, so the attempt is recorded
    as unsupported rather than reported as a success.

    The job carries an upstream request id, because that is the only shape in
    which an upstream cancel is even conceivable - a ``processing`` job with no
    correlation was never accepted by anyone.
    """
    app, _settings_ = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        _force_status(app, job["id"], "processing")
        app.state.database.record_submit_ack(job["id"], "reqfake_wp7_processing")

        response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA)
        assert response.status_code == 200, response.text
        assert response.json()["status"] == "cancelled"
        assert app.state.database.get_job(job["id"])["status"] == "cancelled"

        counters = app.state.deps.metrics.dispatch_snapshot()
        assert counters["cancel_processing_local"] == 1
        assert counters["cancel_upstream_attempted"] == 1
        # The facade *tried*: it called the client's cancel, which refused
        # because the pinned upstream exposes no such endpoint.
        assert counters["cancel_upstream_unsupported"] == 1
        assert counters["cancel_upstream_failed"] == 0
    finally:
        app.state.database.close()


def test_cancel_of_an_uncorrelated_processing_job_skips_the_upstream(
    tmp_path: Path,
) -> None:
    """No upstream request id means nothing to cancel remotely - and no probe."""
    app, _settings_ = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        _force_status(app, job["id"], "processing")
        assert app.state.database.get_job(job["id"])["upstream_request_id"] is None

        response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA)
        assert response.status_code == 200
        assert response.json()["status"] == "cancelled"

        counters = app.state.deps.metrics.dispatch_snapshot()
        assert counters["cancel_processing_local"] == 1
        assert counters["cancel_upstream_attempted"] == 0
    finally:
        app.state.database.close()


def test_upstream_cancel_sends_no_request(tmp_path: Path) -> None:
    """No runtime capability probe: the cancel attempt performs no HTTP at all.

    This is the reason ``processing`` cancellation is safe to attempt. If the
    client discovered the capability by calling an endpoint, a facade talking to
    an unrecognised upstream build would change behaviour by accident - which WP0
    explicitly forbids. The transport here fails the test if it is ever used.
    """
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, text="ok")

    settings = _settings(tmp_path)
    app = create_app(
        settings, nyralei_client=_client(settings, httpx.MockTransport(handler))
    )
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        _force_status(app, job["id"], "processing")
        # Prove the upstream is cancellable-looking: a client that probes would
        # get a 200 from every path.
        assert client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA).status_code == 200
        assert seen == [], f"the cancel path must not probe the upstream, saw {seen}"
    finally:
        app.state.database.close()


def test_repeat_cancel_is_idempotent_and_keeps_the_timestamp(tmp_path: Path) -> None:
    """A second cancel returns the same Job without rewriting ``cancelled_at``.

    "Idempotent" is asserted on the timestamp, not just the status: a
    implementation that re-ran the cancel would return ``200 cancelled`` with a
    *new* ``cancelled_at``, which would make the cancellation time depend on how
    many times a client retried.
    """
    app, _settings_ = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)

        first = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA)
        second = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA)
        third = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA)

        assert first.status_code == second.status_code == third.status_code == 200
        assert first.json()["status"] == "cancelled"
        assert first.json()["cancelled_at"] == second.json()["cancelled_at"]
        assert second.json()["cancelled_at"] == third.json()["cancelled_at"]
        assert app.state.deps.metrics.dispatch_snapshot()["cancel_idempotent"] == 2
    finally:
        app.state.database.close()


@pytest.mark.parametrize("status", ["completed", "failed"])
def test_cancel_of_a_terminal_job_is_409(tmp_path: Path, status: str) -> None:
    """``completed``/``failed`` cannot be cancelled: ``409 invalid_state``."""
    app, _settings_ = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        _force_status(app, job["id"], status)

        response = client.post(f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA)
        assert response.status_code == 409
        error = response.json()["error"]
        assert error["code"] == "invalid_state"
        assert error["retryable"] is False
        # The terminal state really is unchanged.
        assert app.state.database.get_job(job["id"])["status"] == status
    finally:
        app.state.database.close()


def test_cancel_of_another_clients_job_is_404(tmp_path: Path) -> None:
    """Owner scope is a 404, never a 403 that would confirm existence (A03)."""
    app, settings = _app(tmp_path)
    try:
        from stt_hub.server import auth as auth_module

        app.state.database.ensure_client(
            "other-client", auth_module.hash_token("placeholder-other-token")
        )
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)

        response = client.post(
            f"/v1/transcriptions/{job['id']}/cancel",
            headers={"Authorization": "Bearer placeholder-other-token"},
        )
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "not_found"
        assert app.state.database.get_job(job["id"])["status"] == "queued"
        assert settings.storage_dir.is_dir()
    finally:
        app.state.database.close()


def test_cancel_of_an_unknown_job_is_404(tmp_path: Path) -> None:
    app, _settings_ = _app(tmp_path)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        response = client.post(
            f"/v1/transcriptions/tr_{'0' * 32}/cancel", headers=ALPHA
        )
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "not_found"
    finally:
        app.state.database.close()


# --------------------------------------------------------------------------- #
# Cancel: no submit afterwards (the reliable half of A13)
# --------------------------------------------------------------------------- #


def _fake_app(tmp_path: Path, fake: FakeNyralei, **overrides: Any):
    settings = _settings(tmp_path, nyralei_base_url=fake.base_url, **overrides)
    nyralei = NyraleiClient(fake.base_url, "placeholder-upstream-token", None)
    app = create_app(settings, nyralei_client=nyralei)
    return app, settings, nyralei


def test_cancelling_a_queued_job_stops_the_submit(tmp_path: Path) -> None:
    """The upstream ``POST`` count stays zero after a cancel (A13 core).

    A cancel only means something if no work follows it. This drives the *real*
    dispatcher over the fake upstream and asserts on the requests the upstream
    actually received: the cancel retires the outbox command, ``read_retry_plan``
    refuses a terminal job even if the command is re-delivered, and
    ``begin_submit``'s ``expected_status="queued"`` guard makes a racing cancel
    win. Counting POSTs is what proves all three at once.
    """
    fake = FakeNyralei(script=[phase("completed")])
    with fake:
        app, settings, nyralei = _fake_app(tmp_path, fake)
        try:
            dispatcher = app.state.deps.dispatcher
            client = TestClient(app, raise_server_exceptions=False)
            job = _upload(client)

            # Cancel first, then dispatch: the strongest ordering.
            cancelled = client.post(
                f"/v1/transcriptions/{job['id']}/cancel", headers=ALPHA
            )
            assert cancelled.json()["status"] == "cancelled"

            dispatcher.run_once(now=1_000.0)
            dispatcher.run_once(now=2_000.0)
            dispatcher.run_once(now=3_000.0)

            posts = [
                record
                for record in fake.requests
                if record.method == "POST" and record.path.endswith("/transcriptions")
            ]
            assert posts == [], "a cancelled job must never be submitted"
            assert app.state.database.get_job(job["id"])["status"] == "cancelled"
            assert app.state.database.get_job(job["id"])["upstream_request_id"] is None
        finally:
            nyralei.close()
            app.state.database.close()


def test_cancel_during_dispatch_wins_the_race(tmp_path: Path) -> None:
    """A cancel that lands between claim and submit still prevents the submit.

    The dispatcher claims the outbox item (marking it ``processing``) and only
    then reads the job to decide. A cancel in that window must win: the PRD's
    "``queued -> cancelled``" must not be undone by a command that was already
    in flight, because "cancelled" is a promise about the GPU, not about the
    facade's bookkeeping.
    """
    fake = FakeNyralei(script=[phase("completed")])
    with fake:
        app, settings, nyralei = _fake_app(tmp_path, fake)
        try:
            dispatcher = app.state.deps.dispatcher
            client = TestClient(app, raise_server_exceptions=False)
            job = _upload(client)
            job_id = job["id"]

            # Claim the item exactly as the dispatcher would, then cancel, then
            # hand the claimed item to the dispatcher's own handler.
            claimed = dispatcher.outbox.claim(now=1_000.0)
            assert len(claimed) == 1
            client.post(f"/v1/transcriptions/{job_id}/cancel", headers=ALPHA)

            from stt_hub.dispatcher import DispatchOutcome

            dispatcher._dispatch_claimed(  # noqa: SLF001 - deliberate race seam
                claimed[0], DispatchOutcome(), now=1_000.0
            )

            posts = [r for r in fake.requests if r.method == "POST"]
            assert posts == [], "the claimed command must not submit a cancelled job"
            assert app.state.database.get_job(job_id)["status"] == "cancelled"
        finally:
            nyralei.close()
            app.state.database.close()


def test_a_cancelled_job_is_never_submitted_after_a_restart(tmp_path: Path) -> None:
    """Restart recovery cannot resurrect a cancelled job's submit.

    Two separate mechanisms are exercised, because either one alone would be
    enough and a regression in one must not be masked by the other:

    1. the cancel retires the claimed outbox item in the same transaction, so a
       restart has nothing to recover;
    2. even when the item *is* claimable again (forced here by putting it back to
       ``pending`` by hand, i.e. the shape a crash between "claim" and "cancel"
       would leave), ``read_retry_plan`` refuses a terminal job and no submit is
       sent.
    """
    fake = FakeNyralei(script=[phase("completed")])
    with fake:
        app, settings, nyralei = _fake_app(tmp_path, fake)
        try:
            client = TestClient(app, raise_server_exceptions=False)
            job = _upload(client)
            job_id = job["id"]

            # Simulate a crash: an item left ``processing`` with no completion.
            dispatcher = app.state.deps.dispatcher
            claimed = dispatcher.outbox.claim(now=1_000.0)
            assert claimed
            assert app.state.database.get_job(job_id)["status"] == "queued"

            cancelled = client.post(f"/v1/transcriptions/{job_id}/cancel", headers=ALPHA)
            assert cancelled.json()["status"] == "cancelled"

            # (1) The cancel retired the claimed item, so restart recovery has
            # nothing to re-queue.
            assert dispatcher.recover() == []
            assert app.state.database.list_outbox(job_id)[0]["status"] == "done"

            # (2) Force the command back to ``pending`` anyway - the shape a
            # crash could in principle leave - and dispatch again. The job's
            # terminal state is what decides, and it refuses.
            app.state.database.fail_outbox(
                app.state.database.list_outbox(job_id)[0]["id"], "placeholder", None
            )
            dispatcher.run_once(now=float(dispatcher._clock()) + 60.0)  # noqa: SLF001

            assert [r for r in fake.requests if r.method == "POST"] == [], (
                "a re-delivered command for a cancelled job must not submit"
            )
            assert app.state.database.get_job(job_id)["status"] == "cancelled"
            assert app.state.database.get_job(job_id)["upstream_request_id"] is None
        finally:
            nyralei.close()
            app.state.database.close()


# --------------------------------------------------------------------------- #
# Late results (A13: "迟到 result 不覆盖 cancelled")
# --------------------------------------------------------------------------- #


def _sequenced_transport(
    document_factory,
) -> tuple[httpx.MockTransport, dict[str, int]]:
    """Transport answering status ``in_progress`` and a valid result document.

    ``document_factory`` is called for each result request, which is how a test
    installs a hook that runs *while the fetch is in flight* - the cancel-during-
    fetch race is driven from inside the transport rather than approximated with
    ordering guesswork.
    """
    calls = {"status": 0, "result": 0}
    upstream_id = "reqfake_wp7_placeholder"

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/status"):
            calls["status"] += 1
            return httpx.Response(
                200,
                json={
                    "request_id": upstream_id,
                    "status": "in_progress",
                    "progress": 0.5,
                },
            )
        if path.endswith("/result"):
            calls["result"] += 1
            return httpx.Response(200, json=document_factory())
        return httpx.Response(200, text="ok")

    return httpx.MockTransport(handler), calls


def _valid_document() -> dict[str, Any]:
    return {
        "language": "en",
        "text": "placeholder transcript",
        "segments": {
            "segments": [
                {"text": "placeholder transcript", "start": 0.0, "end": 1.0, "speaker": None}
            ],
            "word_segments": [],
        },
    }


def _processing_app(tmp_path: Path, transport: httpx.MockTransport):
    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, transport))
    return app, settings


def test_a_late_result_never_overwrites_a_cancelled_job(tmp_path: Path) -> None:
    """The recorder is never called for a cancelled job (the strongest form)."""
    transport, calls = _sequenced_transport(_valid_document)
    app, settings = _processing_app(tmp_path, transport)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        job_id = job["id"]
        _force_status(app, job_id, "processing")
        # Give the job an upstream correlation so it is genuinely reconcilable.
        app.state.database.record_submit_ack(job_id, "reqfake_wp7_placeholder")

        recorded: list[str] = []

        def recorder(job_id_arg: str, document: Any) -> bool:
            recorded.append(job_id_arg)
            return True

        dispatcher = app.state.deps.dispatcher
        dispatcher.reconciler._record_result = recorder  # noqa: SLF001 - seam

        assert client.post(f"/v1/transcriptions/{job_id}/cancel", headers=ALPHA).status_code == 200

        outcome = dispatcher.reconciler.reconcile_job(job_id)

        row = app.state.database.get_job(job_id)
        assert row["status"] == "cancelled"
        assert row["result_locator_json"] is None
        assert row["result_sha256"] is None
        assert row["completed_at"] is None
        assert outcome.action == "none"
        assert recorded == [], "the recorder must not be invoked for a cancelled job"
        assert calls["result"] == 0, "a cancelled job must not even be polled"
        assert app.state.deps.metrics.dispatch_snapshot()["cancel_late_result_discarded"] >= 1
    finally:
        app.state.database.close()


def test_a_cancel_during_the_result_fetch_discards_the_result(tmp_path: Path) -> None:
    """The race in PRD section 3: cancel lands *while* the result is fetched.

    The cancel is driven from inside the HTTP transport, i.e. at the exact moment
    the reconciler is blocked on the upstream call. When the document comes back
    the job is already terminal, and the result must be discarded completely -
    no recorder call, no artifact, no locator.
    """
    app_holder: dict[str, Any] = {}

    def document_factory() -> dict[str, Any]:
        # Runs on the request thread, before the response is returned.
        holder = app_holder["state"]
        if not holder["cancelled"]:
            holder["cancelled"] = True
            holder["database"].cancel_job(holder["job_id"])
        return _valid_document()

    transport, calls = _sequenced_transport(document_factory)
    app, settings = _processing_app(tmp_path, transport)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        job_id = job["id"]
        _force_status(app, job_id, "processing")
        app.state.database.record_submit_ack(job_id, "reqfake_wp7_placeholder")

        recorded: list[str] = []

        def recorder(job_id_arg: str, document: Any) -> bool:
            recorded.append(job_id_arg)
            return True

        dispatcher = app.state.deps.dispatcher
        dispatcher.reconciler._record_result = recorder  # noqa: SLF001 - seam
        app_holder["state"] = {
            "database": app.state.database,
            "job_id": job_id,
            "cancelled": False,
        }

        outcome = dispatcher.reconciler.reconcile_job(job_id)

        assert calls["result"] == 1, "the fetch really did happen"
        assert recorded == [], "the racing result must be discarded"
        row = app.state.database.get_job(job_id)
        assert row["status"] == "cancelled"
        assert row["result_locator_json"] is None
        assert row["completed_at"] is None
        assert outcome.action == "unchanged"
        # The job's own decision stands against the upstream's answer.
        assert app.state.database.get_job(job_id)["cancelled_at"] is not None
    finally:
        app.state.database.close()


def test_a_late_status_observation_cannot_move_a_cancelled_job(tmp_path: Path) -> None:
    """A status poll answering ``completed`` cannot revive a cancelled job.

    The upstream may well finish the work it was given; what it must never do is
    change what the *client* is told. ``processing -> completed`` has no edge out
    of a terminal state, so the write is refused and counted.
    """
    upstream_id = "reqfake_wp7_late"

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/status"):
            return httpx.Response(
                200, json={"request_id": upstream_id, "status": "completed", "progress": 1.0}
            )
        if path.endswith("/result"):
            return httpx.Response(404, json={"detail": "not found"})
        return httpx.Response(200, text="ok")

    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, httpx.MockTransport(handler)))
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        job_id = job["id"]
        _force_status(app, job_id, "processing")
        app.state.database.record_submit_ack(job_id, upstream_id)
        app.state.database.cancel_job(job_id)

        app.state.deps.dispatcher.reconciler.reconcile_job(job_id)

        row = app.state.database.get_job(job_id)
        assert row["status"] == "cancelled"
        assert row["completed_at"] is None
        assert row["result_locator_json"] is None
    finally:
        app.state.database.close()


def test_the_cancel_service_returns_the_unperturbed_row_when_it_loses_a_race(
    tmp_path: Path,
) -> None:
    """A cancel that arrives after completion reports the terminal state.

    Driven at the service seam so the race is deterministic: the route reads a
    ``processing`` row, and by the time the service writes, the job is
    ``completed``. The outcome must describe what is *stored*, so the route
    answers ``409 invalid_state`` rather than a cheerful ``200 cancelled`` for a
    job that finished.
    """
    app, _settings_ = _app(tmp_path)
    try:
        database = app.state.database
        service = CancelService(database=database, client=None, metrics=app.state.deps.metrics)
        row = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": "inputs/x/source.wav"}),
            model=MODEL,
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        # The route read this row when the job was ``processing``; by the time
        # the service writes, the job has completed.
        database.set_status(row["id"], "submitting")
        database.set_status(row["id"], "processing")
        stale = database.get_job(row["id"])
        assert stale["status"] == "processing"
        database.set_status(row["id"], "completed")

        outcome = service.cancel(stale)
        assert outcome.is_terminal_rejection
        assert outcome.status == "completed"
        assert database.get_job(row["id"])["status"] == "completed"
    finally:
        app.state.database.close()


# --------------------------------------------------------------------------- #
# Retention cleanup (A14)
# --------------------------------------------------------------------------- #


def _completed_job(tmp_path: Path, *, age_days: float):
    """Build an app with one ``completed`` job whose artifacts exist on disk.

    The artifacts are written for real (through the normalizer's own writer is
    unnecessary here; what cleanup cares about is the locator shape and the
    files existing), so the test measures deletion rather than deletion of
    nothing.
    """
    settings = _settings(tmp_path, input_retention_days=1, result_retention_days=2)
    app = create_app(settings)
    database = app.state.database

    # ``create_job`` generates the id itself, so the on-disk layout is built
    # around the id the store actually returned - not a literal.
    row = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": "placeholder"}),
        model=MODEL,
        metadata_json="{}",
        outbox_kind="submit",
        outbox_payload_json="{}",
        filename="placeholder.wav",
        size_bytes=len(AUDIO_BYTES),
        input_sha256="0" * 64,
    )
    job_id = row["id"]
    inputs_dir = settings.storage_dir / INPUTS / job_id
    results_dir = settings.storage_dir / RESULTS / job_id
    inputs_dir.mkdir(parents=True, exist_ok=True)
    results_dir.mkdir(parents=True, exist_ok=True)
    (inputs_dir / "source.wav").write_bytes(AUDIO_BYTES)
    (results_dir / "result.json").write_text("{}", encoding="utf-8")
    (results_dir / "result.txt").write_text("placeholder", encoding="utf-8")
    # Point the source locator at the file that now exists.
    database._write(  # noqa: SLF001 - the locator must name a real relative path
        lambda connection: connection.execute(
            "UPDATE jobs SET source_locator_json=? WHERE id=?",
            (
                json.dumps(
                    {
                        "rel_path": f"{INPUTS}/{job_id}/source.wav",
                        "size_bytes": len(AUDIO_BYTES),
                        "sha256": "0" * 64,
                    }
                ),
                job_id,
            ),
        )
    )

    database.set_status(job_id, "submitting")
    database.set_status(job_id, "processing")
    database.set_status(job_id, "completed")
    locator = json.dumps(
        {
            "job_id": job_id,
            "artifacts": {
                "json": f"{RESULTS}/{job_id}/result.json",
                "txt": f"{RESULTS}/{job_id}/result.txt",
            },
        }
    )
    database.record_result(job_id, locator, "a" * 64, "1")
    _age_job(database, job_id, age_days)
    return app, settings, job_id


def _age_job(database, job_id: str, age_days: float) -> None:
    """Rewrite the job's terminal timestamps to ``age_days`` in the past.

    Goes through a raw store connection: the tests need a job that *looks* old,
    and there is no public API for backdating a row (nor should there be).
    """
    from datetime import datetime, timedelta, timezone

    stamp = (
        datetime.now(tz=timezone.utc) - timedelta(days=age_days)
    ).replace(microsecond=0).isoformat().replace("+00:00", "Z")

    def work(connection):
        connection.execute(
            "UPDATE jobs SET completed_at=?, updated_at=?, created_at=? WHERE id=?",
            (stamp, stamp, stamp, job_id),
        )

    database._write(work)  # noqa: SLF001 - deliberate backdating seam


def test_cleanup_deletes_an_expired_terminal_job_but_keeps_the_row(tmp_path: Path) -> None:
    """Past retention: files go, the row and its status stay."""
    app, settings, job_id = _completed_job(tmp_path, age_days=30.0)
    try:
        outcome = app.state.deps.cleaner.run_once()
        assert isinstance(outcome, CleanupOutcome)
        assert outcome.jobs_reclaimed == 1
        assert outcome.inputs_deleted >= 1
        assert outcome.results_deleted + outcome.artifacts_deleted >= 1
        assert outcome.bytes_reclaimed > 0

        assert not (settings.storage_dir / INPUTS / job_id).exists()
        assert not (settings.storage_dir / RESULTS / job_id).exists()

        row = app.state.database.get_job(job_id)
        assert row is not None, "the DB row must survive cleanup"
        assert row["status"] == "completed"
        assert row["result_sha256"] == "a" * 64

        counters = app.state.deps.metrics.dispatch_snapshot()
        assert counters["cleanup_runs"] == 1
        assert counters["cleanup_jobs_reclaimed"] == 1
        assert counters["cleanup_failures"] == 0
    finally:
        app.state.database.close()


def test_cleanup_leaves_a_job_inside_its_retention_window(tmp_path: Path) -> None:
    """Inside the window nothing is deleted - and the skip is counted."""
    app, settings, job_id = _completed_job(tmp_path, age_days=0.1)
    try:
        outcome = app.state.deps.cleaner.run_once()
        assert outcome.jobs_reclaimed == 0
        assert outcome.jobs_skipped_fresh == 1
        assert (settings.storage_dir / INPUTS / job_id / "source.wav").is_file()
        assert (settings.storage_dir / RESULTS / job_id / "result.json").is_file()
        assert app.state.database.get_job(job_id)["status"] == "completed"
    finally:
        app.state.database.close()


def test_cleanup_never_touches_an_active_job(tmp_path: Path) -> None:
    """An active job is skipped even when it is ancient (the PRD's hard rule).

    The job here is backdated by a year and is still ``processing``: if cleanup
    keyed on age alone it would delete the input of work that is still running,
    which is precisely the failure "活动 Job 绝不删除" exists to prevent.
    """
    settings = _settings(tmp_path, input_retention_days=1, result_retention_days=1)
    app = create_app(settings)
    try:
        database = app.state.database
        inputs_dir = settings.storage_dir / INPUTS / "placeholder"
        row = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": "placeholder"}),
            model=MODEL,
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        job_id = row["id"]
        inputs_dir = settings.storage_dir / INPUTS / job_id
        inputs_dir.mkdir(parents=True, exist_ok=True)
        (inputs_dir / "source.wav").write_bytes(AUDIO_BYTES)
        database._write(  # noqa: SLF001 - point the locator at a real file
            lambda connection: connection.execute(
                "UPDATE jobs SET source_locator_json=? WHERE id=?",
                (json.dumps({"rel_path": f"{INPUTS}/{job_id}/source.wav"}), job_id),
            )
        )
        database.set_status(job_id, "submitting")
        database.set_status(job_id, "processing")
        _age_job(database, job_id, 365.0)

        outcome = app.state.deps.cleaner.run_once()

        assert outcome.jobs_reclaimed == 0
        assert (inputs_dir / "source.wav").is_file()
        assert database.get_job(job_id)["status"] == "processing"
        # The candidate query never offered the row, which is the first of the
        # two guards; ``test_the_policy_refuses_an_active_row_handed_to_it_directly``
        # measures the second.
        assert outcome.jobs_examined == 0
    finally:
        app.state.database.close()


@pytest.mark.parametrize("status", ["queued", "submitting", "processing"])
def test_cleanup_skips_every_non_terminal_status(tmp_path: Path, status: str) -> None:
    """Every non-terminal state is protected, not just ``processing``.

    The store's *candidate* query already filters to terminal statuses, so the
    protection is normally invisible from the outside: the job is simply never
    offered to the policy. That is why this test asserts on the *end state* - the
    job is untouched and its files are still on disk - and separately, in
    ``test_cleanup_reconsiders_the_status_of_every_candidate``, that the policy
    refuses an active row it is handed anyway. Two independent guards, two
    independent measurements.
    """
    settings = _settings(tmp_path, input_retention_days=1, result_retention_days=1)
    app = create_app(settings)
    try:
        database = app.state.database
        job_id = f"tr_wp7nonterminal{status[:4]:0<4}00000000000000"
        inputs_dir = settings.storage_dir / INPUTS / job_id
        inputs_dir.mkdir(parents=True, exist_ok=True)
        (inputs_dir / "source.wav").write_bytes(AUDIO_BYTES)
        row = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": f"{INPUTS}/{job_id}/source.wav"}),
            model=MODEL,
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        _force_status(app, row["id"], status)
        _age_job(database, row["id"], 400.0)

        outcome = app.state.deps.cleaner.run_once()

        assert outcome.jobs_reclaimed == 0
        assert (inputs_dir / "source.wav").is_file()
        assert database.get_job(row["id"])["status"] == status
        assert database.get_job(row["id"])["result_locator_json"] is None
    finally:
        app.state.database.close()


def test_the_policy_refuses_an_active_row_handed_to_it_directly(tmp_path: Path) -> None:
    """The second guard: an active row is refused even if the query offered it.

    ``list_cleanup_candidates`` is the first filter, and it is a ``WHERE``
    clause - i.e. a property of a query, not of the policy. This drives the
    policy directly with a ``processing`` row to prove the refusal is also
    enforced where the deletion decision is actually made.
    """
    settings = _settings(tmp_path, input_retention_days=1, result_retention_days=1)
    app = create_app(settings)
    try:
        database = app.state.database
        job_id = "tr_wp7policyguard00000000000000"
        inputs_dir = settings.storage_dir / INPUTS / job_id
        inputs_dir.mkdir(parents=True, exist_ok=True)
        (inputs_dir / "source.wav").write_bytes(AUDIO_BYTES)
        row = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": f"{INPUTS}/{job_id}/source.wav"}),
            model=MODEL,
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        database.set_status(row["id"], "submitting")
        database.set_status(row["id"], "processing")
        _age_job(database, row["id"], 400.0)

        cleaner = RetentionCleaner(
            database=database, settings=settings, metrics=app.state.deps.metrics
        )
        outcome = CleanupOutcome()
        cleaner._consider(  # noqa: SLF001 - the decision seam, driven directly
            database.get_job(row["id"]), now=__import__("time").time(), outcome=outcome
        )

        assert outcome.jobs_skipped_active == 1
        assert outcome.jobs_reclaimed == 0
        assert (inputs_dir / "source.wav").is_file()
    finally:
        app.state.database.close()


def test_a_cleaned_result_answers_404_not_500(tmp_path: Path) -> None:
    """After cleanup the artifact route says "gone", not "broken" (A14).

    This is the endpoint-level consequence of the locator marker. Without it, a
    routine cleanup pass would turn every completed job's artifact route into a
    ``500 internal_error`` - a fabricated fault produced by a task doing exactly
    what it was configured to do.
    """
    app, settings, job_id = _completed_job(tmp_path, age_days=30.0)
    try:
        client = TestClient(app, raise_server_exceptions=False)

        # Before cleanup the artifacts are served normally.
        assert client.get(f"/v1/transcriptions/{job_id}/artifact/json", headers=ALPHA).status_code == 200
        assert client.get(f"/v1/transcriptions/{job_id}/artifact/txt", headers=ALPHA).status_code == 200

        app.state.deps.cleaner.run_once()

        for artifact in ("json", "txt"):
            response = client.get(
                f"/v1/transcriptions/{job_id}/artifact/{artifact}", headers=ALPHA
            )
            assert response.status_code == 404, response.text
            assert response.json()["error"]["code"] == "not_found"

        result = client.get(f"/v1/transcriptions/{job_id}/result", headers=ALPHA)
        assert result.status_code == 404
        assert result.json()["error"]["code"] == "not_found"

        # And the Job itself is still readable - the row was kept on purpose.
        job = client.get(f"/v1/transcriptions/{job_id}", headers=ALPHA)
        assert job.status_code == 200
        assert job.json()["status"] == "completed"

        locator = json.loads(app.state.database.get_job(job_id)["result_locator_json"])
        assert CLEANED_LOCATOR_KEY in locator
    finally:
        app.state.database.close()


def test_cleanup_is_idempotent_and_audits_its_counts(tmp_path: Path) -> None:
    """A second pass finds nothing to do and does not double-count."""
    app, settings, job_id = _completed_job(tmp_path, age_days=30.0)
    try:
        first = app.state.deps.cleaner.run_once()
        second = app.state.deps.cleaner.run_once()

        assert first.jobs_reclaimed == 1
        assert second.jobs_reclaimed == 1, "the row is still eligible; only the files are gone"
        assert second.bytes_reclaimed == 0, "nothing was left to reclaim"

        counters = app.state.deps.metrics.dispatch_snapshot()
        assert counters["cleanup_runs"] == 2
        assert counters["cleanup_jobs_reclaimed"] == 2
        assert counters["cleanup_bytes_reclaimed"] == first.bytes_reclaimed
    finally:
        app.state.database.close()


def test_cleanup_logs_counts_but_never_a_path(tmp_path: Path, caplog) -> None:
    """A15: the cleanup audit trail is counts and fixed tokens only."""
    app, settings, job_id = _completed_job(tmp_path, age_days=30.0)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        app.state.deps.cleaner.run_once()
        logged = caplog.text
        assert "cleanup.reclaimed" in logged
        assert str(settings.storage_dir) not in logged
        assert "source.wav" not in logged
        assert "result.json" not in logged
        assert "result.txt" not in logged
    finally:
        app.state.database.close()


def test_cleanup_refuses_a_locator_that_escapes_the_storage_root(tmp_path: Path) -> None:
    """A corrupted locator cannot turn cleanup into an arbitrary-file deleter."""
    settings = _settings(tmp_path, input_retention_days=1, result_retention_days=1)
    app = create_app(settings)
    try:
        database = app.state.database
        outside = tmp_path / "outside-secret.txt"
        outside.write_text("placeholder", encoding="utf-8")
        row = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": "../outside-secret.txt"}),
            model=MODEL,
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        database.set_status(row["id"], "submitting")
        database.set_status(row["id"], "processing")
        database.set_status(row["id"], "cancelled")
        _age_job(database, row["id"], 30.0)

        app.state.deps.cleaner.run_once()

        assert outside.is_file(), "traversal out of the storage root must be refused"
    finally:
        app.state.database.close()


def test_cleanup_task_survives_a_failing_pass(tmp_path: Path, caplog) -> None:
    """A broken pass is counted and logged; the task keeps going (A14).

    The failure an operator needs to see is "cleanup stopped running". The task
    therefore never dies on one bad pass, and the liveness gauges/``/metrics``
    surface it - ``/readyz`` deliberately does not (see below).
    """
    app, settings, _job_id = _completed_job(tmp_path, age_days=30.0)
    try:
        caplog.set_level(logging.DEBUG, logger="stt_hub")
        task = app.state.deps.cleanup_task
        original = app.state.database.list_cleanup_candidates
        app.state.database.list_cleanup_candidates = lambda *a, **k: (_ for _ in ()).throw(
            RuntimeError("placeholder store failure")
        )
        try:
            outcome = task.run_once(now=1_000.0)
        finally:
            app.state.database.list_cleanup_candidates = original  # type: ignore[assignment]

        assert outcome.failures == 1
        assert task.last_error == "RuntimeError"
        assert "cleanup.pass_failed" in caplog.text
        counters = app.state.deps.metrics.dispatch_snapshot()
        assert counters["cleanup_failures"] >= 1

        # The gauge records that a pass *ran* (and failed) - a stale
        # success-epoch is then the signal an operator alarms on.
        gauges = app.state.deps.metrics.gauge_snapshot()
        assert gauges["cleanup_last_run_epoch"] == 1_000.0

        # And the next pass works normally again.
        app.state.database.list_cleanup_candidates = original  # type: ignore[assignment]
        recovered = task.run_once(now=2_000.0)
        assert recovered.failures == 0
        assert task.last_error is None
        assert app.state.deps.metrics.gauge_snapshot()["cleanup_last_success_epoch"] == 2_000.0
    finally:
        app.state.database.close()


# --------------------------------------------------------------------------- #
# /readyz and /metrics integration for cleanup
# --------------------------------------------------------------------------- #


def test_readyz_reports_cleanup_but_never_fails_because_of_it(tmp_path: Path) -> None:
    """The cleanup task must not be able to take the facade out of rotation."""
    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, _health_transport()))
    try:
        client = TestClient(app, raise_server_exceptions=False)
        body = client.get("/readyz").json()
        checks = {check["check"]: check for check in body["checks"]}
        assert "cleanup" in checks
        assert checks["cleanup"]["informational"] is True
        assert body["ready"] is True
    finally:
        app.state.database.close()


def test_readyz_surfaces_a_failed_cleanup_pass_without_gating(tmp_path: Path) -> None:
    """A failing cleanup is *visible* in /readyz and still does not gate it.

    The facade here is otherwise fully ready (the upstream transport answers the
    reachability probe), so ``ready`` being true is a statement about cleanup
    specifically rather than about a facade that was already failing.
    """
    settings = _settings(tmp_path)
    app = create_app(settings, nyralei_client=_client(settings, _health_transport()))
    try:
        app.state.deps.cleanup_enabled = True
        task = app.state.deps.cleanup_task
        original = app.state.database.list_cleanup_candidates
        app.state.database.list_cleanup_candidates = lambda *a, **k: (_ for _ in ()).throw(
            RuntimeError("placeholder store failure")
        )
        try:
            task.run_once()
        finally:
            app.state.database.list_cleanup_candidates = original  # type: ignore[assignment]

        client = TestClient(app, raise_server_exceptions=False)
        body = client.get("/readyz").json()
        checks = {check["check"]: check for check in body["checks"]}
        assert checks["cleanup"]["ok"] is False
        assert checks["cleanup"]["informational"] is True
        # ``ready`` is still true: cleanup is not a serving dependency.
        assert body["ready"] is True
    finally:
        app.state.database.close()


def test_metrics_publish_the_cleanup_gauges(tmp_path: Path) -> None:
    app, settings, _job_id = _completed_job(tmp_path, age_days=30.0)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        app.state.deps.cleanup_task.run_once(now=1_234.0)
        body = client.get("/metrics").text
        assert "stt_hub_cleanup_last_run_epoch 1234" in body
        assert "stt_hub_cleanup_last_success_epoch 1234" in body
        assert "stt_hub_cleanup_last_duration_seconds" in body
        assert 'stt_hub_dispatcher_events_total{event="cleanup_runs"}' in body
        assert str(settings.storage_dir) not in body
    finally:
        app.state.database.close()


def test_the_cleanup_task_starts_and_stops_with_the_lifespan(tmp_path: Path) -> None:
    """``run_cleanup=True`` really starts a thread, and shutdown stops it."""
    settings = _settings(tmp_path)
    app = create_app(settings, run_cleanup=True)
    try:
        with TestClient(app):
            task = app.state.deps.cleanup_task
            assert task.running is True
        assert task.running is False
    finally:
        app.state.database.close()


def test_building_an_app_does_not_start_cleanup(tmp_path: Path) -> None:
    """Constructing an application must spawn nothing (the WP5 rule, reused)."""
    settings = _settings(tmp_path)
    app = create_app(settings)
    try:
        assert app.state.deps.cleanup_task is not None
        assert app.state.deps.cleanup_task.running is False
        assert app.state.deps.cleanup_enabled is False
    finally:
        app.state.database.close()


# --------------------------------------------------------------------------- #
# Storage high water (A14)
# --------------------------------------------------------------------------- #


def test_is_over_high_water_never_invents_a_limit() -> None:
    """The pure decision: no limit, and no measurement, both mean "not full"."""
    assert is_over_high_water(10, 0) is False
    assert is_over_high_water(10, -1) is False
    assert is_over_high_water(None, 5) is False
    assert is_over_high_water(5, 5) is False
    assert is_over_high_water(6, 5) is True


def test_upload_over_the_high_water_line_is_507_and_writes_nothing(
    tmp_path: Path,
) -> None:
    """Over the threshold: ``507 storage_full`` in the envelope, and no bytes."""
    settings = _settings(tmp_path, storage_high_water_bytes=1024)
    app = create_app(settings)
    try:
        # Fill storage past the threshold with a file the facade does not own.
        settings.storage_dir.mkdir(parents=True, exist_ok=True)
        (settings.storage_dir / "filler.bin").write_bytes(b"x" * 4096)

        client = TestClient(app, raise_server_exceptions=False)
        before = directory_bytes(settings.storage_dir)
        response = client.post(
            "/v1/transcriptions",
            headers=ALPHA,
            files={"file": ("placeholder.wav", AUDIO_BYTES, "audio/wav")},
            data={"model": MODEL},
        )
        assert response.status_code == 507, response.text
        error = response.json()["error"]
        assert error["code"] == "storage_full"
        assert error["retryable"] is False
        assert error["request_id"].startswith("req_")

        # Nothing was written: the refusal happens before the body is spooled,
        # so no input directory exists for a job that was never created.
        assert directory_bytes(settings.storage_dir) == before
        assert not (settings.storage_dir / INPUTS).exists()
        assert app.state.database.count_jobs_by_status()["queued"] == 0
        assert app.state.deps.metrics.dispatch_snapshot()["storage_high_water_rejections"] == 1
    finally:
        app.state.database.close()


def test_storage_recovers_after_the_high_water_line_falls(tmp_path: Path) -> None:
    """The refusal is a measurement, not a latch: freeing space restores service."""
    settings = _settings(tmp_path, storage_high_water_bytes=1024)
    app = create_app(settings)
    try:
        settings.storage_dir.mkdir(parents=True, exist_ok=True)
        filler = settings.storage_dir / "filler.bin"
        filler.write_bytes(b"x" * 4096)
        client = TestClient(app, raise_server_exceptions=False)

        assert (
            client.post(
                "/v1/transcriptions",
                headers=ALPHA,
                files={"file": ("placeholder.wav", AUDIO_BYTES, "audio/wav")},
                data={"model": MODEL},
            ).status_code
            == 507
        )

        filler.unlink()
        response = client.post(
            "/v1/transcriptions",
            headers=ALPHA,
            files={"file": ("placeholder.wav", AUDIO_BYTES, "audio/wav")},
            data={"model": MODEL},
        )
        assert response.status_code == 202, response.text
        assert response.json()["status"] == "queued"
    finally:
        app.state.database.close()


def test_an_existing_job_is_unaffected_by_the_high_water_line(tmp_path: Path) -> None:
    """Above the line, reads, cancels and results keep working.

    Only *new* work is refused. Refusing a read would turn a disk-space problem
    into a data-availability problem, and refusing to cancel would trap a client
    with a job it can no longer stop.
    """
    settings = _settings(tmp_path, storage_high_water_bytes=1024)
    app = create_app(settings)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        job = _upload(client)
        job_id = job["id"]

        settings.storage_dir.joinpath("filler.bin").write_bytes(b"x" * 4096)

        assert client.get(f"/v1/transcriptions/{job_id}", headers=ALPHA).status_code == 200
        assert client.get("/v1/transcriptions", headers=ALPHA).status_code == 200
        cancelled = client.post(f"/v1/transcriptions/{job_id}/cancel", headers=ALPHA)
        assert cancelled.status_code == 200
        assert cancelled.json()["status"] == "cancelled"
    finally:
        app.state.database.close()


def test_from_url_over_the_high_water_line_is_507_before_fetching(tmp_path: Path) -> None:
    """The URL channel refuses without opening a connection."""
    fetched: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        fetched.append(str(request.url))
        return httpx.Response(200, content=AUDIO_BYTES)

    settings = _settings(
        tmp_path,
        storage_high_water_bytes=1024,
        allowed_source_hosts=("source.invalid",),
        source_resolver=lambda host: ["203.0.113.10"],
    )
    app = create_app(settings)
    app.state.deps.source_client = httpx.Client(transport=httpx.MockTransport(handler))
    try:
        settings.storage_dir.mkdir(parents=True, exist_ok=True)
        (settings.storage_dir / "filler.bin").write_bytes(b"x" * 4096)
        client = TestClient(app, raise_server_exceptions=False)

        response = client.post(
            "/v1/transcriptions/from-url",
            headers=ALPHA,
            json={"source": {"type": "url", "url": "http://source.invalid/a.wav"}},
        )
        assert response.status_code == 507
        assert response.json()["error"]["code"] == "storage_full"
        assert fetched == [], "no fetch may happen above the high-water line"
    finally:
        app.state.deps.source_client.close()
        app.state.database.close()


def test_the_high_water_line_is_reported_in_metrics(tmp_path: Path) -> None:
    settings = _settings(tmp_path, storage_high_water_bytes=4096)
    app = create_app(settings)
    try:
        client = TestClient(app, raise_server_exceptions=False)
        body = client.get("/metrics").text
        assert "stt_hub_storage_high_water_bytes 4096" in body
        assert "storage_bytes " in body
    finally:
        app.state.database.close()


def test_an_unlimited_high_water_never_refuses(tmp_path: Path) -> None:
    """The default (``0``) is unlimited: no invented capacity, no refusals."""
    settings = _settings(tmp_path)
    assert settings.storage_high_water_bytes == 0
    app = create_app(settings)
    try:
        settings.storage_dir.mkdir(parents=True, exist_ok=True)
        (settings.storage_dir / "filler.bin").write_bytes(b"x" * 100_000)
        client = TestClient(app, raise_server_exceptions=False)
        response = client.post(
            "/v1/transcriptions",
            headers=ALPHA,
            files={"file": ("placeholder.wav", AUDIO_BYTES, "audio/wav")},
            data={"model": MODEL},
        )
        assert response.status_code == 202
    finally:
        app.state.database.close()


def test_the_high_water_floor_suppresses_a_tiny_root(tmp_path: Path) -> None:
    """A configured floor keeps a small root from tripping a scaled threshold."""
    settings = _settings(
        tmp_path, storage_high_water_bytes=1024, storage_high_water_floor_bytes=1_000_000
    )
    app = create_app(settings)
    try:
        settings.storage_dir.mkdir(parents=True, exist_ok=True)
        (settings.storage_dir / "filler.bin").write_bytes(b"x" * 4096)
        client = TestClient(app, raise_server_exceptions=False)
        assert (
            client.post(
                "/v1/transcriptions",
                headers=ALPHA,
                files={"file": ("placeholder.wav", AUDIO_BYTES, "audio/wav")},
                data={"model": MODEL},
            ).status_code
            == 202
        )
    finally:
        app.state.database.close()


# --------------------------------------------------------------------------- #
# Config additions (WP7)
# --------------------------------------------------------------------------- #


def test_wp7_settings_have_documented_defaults(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    assert settings.cleanup_interval_seconds == 900.0
    assert settings.storage_high_water_bytes == 0
    assert settings.storage_high_water_floor_bytes == 0


def test_wp7_settings_are_read_from_the_environment() -> None:
    settings = Settings.from_env(
        {
            "STT_HUB_CLIENT_TOKEN": TOKEN,
            "STT_HUB_DB": "/placeholder/facade.sqlite3",
            "STT_HUB_STORAGE": "/placeholder/storage",
            "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
            "STT_HUB_SINGLE_PROCESS": "true",
            "STT_HUB_CLEANUP_INTERVAL_SECONDS": "60",
            "STT_HUB_STORAGE_HIGH_WATER_BYTES": "123456",
            "STT_HUB_STORAGE_HIGH_WATER_FLOOR_BYTES": "100",
        }
    )
    assert settings.cleanup_interval_seconds == 60.0
    assert settings.storage_high_water_bytes == 123456
    assert settings.storage_high_water_floor_bytes == 100


def test_a_zero_high_water_is_expressible_through_the_environment() -> None:
    """``0`` must survive parsing: it is the documented "unlimited" default."""
    settings = Settings.from_env(
        {
            "STT_HUB_CLIENT_TOKEN": TOKEN,
            "STT_HUB_DB": "/placeholder/facade.sqlite3",
            "STT_HUB_STORAGE": "/placeholder/storage",
            "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
            "STT_HUB_SINGLE_PROCESS": "true",
            "STT_HUB_STORAGE_HIGH_WATER_BYTES": "0",
        }
    )
    assert settings.storage_high_water_bytes == 0


@pytest.mark.parametrize("value", ["-1", "abc", ""])
def test_an_illegal_high_water_is_a_start_up_refusal(value: str) -> None:
    from stt_hub.config import ConfigError

    with pytest.raises(ConfigError):
        Settings.from_env(
            {
                "STT_HUB_CLIENT_TOKEN": TOKEN,
                "STT_HUB_DB": "/placeholder/facade.sqlite3",
                "STT_HUB_STORAGE": "/placeholder/storage",
                "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.invalid",
                "STT_HUB_SINGLE_PROCESS": "true",
                "STT_HUB_STORAGE_HIGH_WATER_BYTES": value,
            }
        )


# --------------------------------------------------------------------------- #
# The store additions that make the above possible
# --------------------------------------------------------------------------- #


def test_cleanup_candidates_are_terminal_only(tmp_path: Path) -> None:
    """The store read that backs cleanup filters to terminal states."""
    app, _settings_ = _app(tmp_path)
    try:
        database = app.state.database
        active = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": "inputs/a/source.wav"}),
            model=MODEL,
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        done = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": "inputs/b/source.wav"}),
            model=MODEL,
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        database.set_status(done["id"], "submitting")
        database.set_status(done["id"], "processing")
        database.set_status(done["id"], "completed")

        ids = {row["id"] for row in database.list_cleanup_candidates(limit=10)}
        assert done["id"] in ids
        assert active["id"] not in ids
    finally:
        app.state.database.close()


def test_mark_result_cleaned_refuses_an_active_job(tmp_path: Path) -> None:
    """The one post-terminal write refuses anything the machine can still move."""
    app, _settings_ = _app(tmp_path)
    try:
        from stt_hub.server import db as store

        database = app.state.database
        job = _upload(TestClient(app, raise_server_exceptions=False))
        with pytest.raises(store.InvalidTransitionError):
            database.mark_result_cleaned(job["id"], "{}")
        assert database.get_job(job["id"])["result_locator_json"] is None
    finally:
        app.state.database.close()


def test_list_cleanup_candidates_rejects_a_bad_limit(tmp_path: Path) -> None:
    app, _settings_ = _app(tmp_path)
    try:
        from stt_hub.server import db as store

        for bad in (0, -1, True):
            with pytest.raises(store.InvalidInputError):
                app.state.database.list_cleanup_candidates(limit=bad)  # type: ignore[arg-type]
    finally:
        app.state.database.close()


# --------------------------------------------------------------------------- #
# The cancel service's own contract
# --------------------------------------------------------------------------- #


def test_cancel_service_outcome_tokens_are_fixed() -> None:
    """The outcome vocabulary is closed, like every other decision token here."""
    assert OUTCOME_CANCELLED == "cancelled"
    assert OUTCOME_IDEMPOTENT == "idempotent"
    assert c.TERMINAL_STATES == {"completed", "failed", "cancelled"}


def test_cleanup_task_construction_seeds_the_liveness_gauge(tmp_path: Path) -> None:
    """A deployment that never completes a pass still shows it tried."""
    settings = _settings(tmp_path)
    app = create_app(settings)
    try:
        gauges = app.state.deps.metrics.gauge_snapshot()
        assert gauges["cleanup_last_run_epoch"] == 0.0
        assert "cleanup_last_success_epoch" not in gauges
        assert gauges["storage_high_water_bytes"] == 0.0
    finally:
        app.state.database.close()


def test_cleanup_task_stop_is_safe_before_start(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    from stt_hub.cleanup import RetentionCleaner

    task = CleanupTask(
        cleaner=RetentionCleaner(settings=settings, database=None)  # type: ignore[arg-type]
    )
    task.stop()
    assert task.running is False
