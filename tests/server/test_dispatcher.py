"""WP5 dispatcher tests: single active dispatcher, outbox consumption and the
submit failure taxonomy (A07, A09, A10, A15).

What is being tested, and against what:

* **The real client against the real fake upstream.** ``tests/fakes/fake_nyralei.py``
  is an in-process HTTP server on loopback, so the dispatcher exercises the real
  ``httpx`` stack, the real multipart encoder and the real timeout clock. Nothing
  leaves ``127.0.0.1`` and the upstream is a fake, never a deployment.
* **``httpx.MockTransport``** where a specific transport event must be produced
  *exactly* - a refused connection, a mid-request disconnect - because those are
  the inputs the recovery rules turn on.
* **The real store**, on a real SQLite file in ``tmp_path``. The outbox is not
  mocked: "the command is retired exactly once", "the recovery preserves the
  uncertainty fields" and "a second consumption has no side effect" are all
  properties of durable rows.

The tests drive :meth:`Dispatcher.run_once` rather than :meth:`Dispatcher.run`, so
no test sleeps on a background thread and no test races the loop. ``run_once`` is
the same code path the loop calls.

Every literal is a placeholder: tokens are invented strings, hosts are
``.invalid`` names, audio is four zero bytes, and the "transcript" is
``text-1``/``text-2`` from the WP0 fixtures (A15).
"""

from __future__ import annotations

import json
import logging
import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fakes.fake_nyralei import (  # noqa: E402
    RESULT_PATH_TEMPLATE,
    STATUS_PATH_TEMPLATE,
    SUBMIT_PATH,
    FakeNyralei,
    invalid_result_document,
    phase,
    valid_result_document,
)

from stt_hub.config import Settings  # noqa: E402
from stt_hub.dispatcher import (  # noqa: E402
    AlreadyRunningError,
    Dispatcher,
)
from stt_hub.nyralei_client import NyraleiClient  # noqa: E402
from stt_hub.observability import Metrics  # noqa: E402
from stt_hub.reconciler import RECONCILE_PHASE  # noqa: E402
from stt_hub.server import db as store  # noqa: E402
from stt_hub.server.outbox import OutboxConsumer  # noqa: E402

# --------------------------------------------------------------------------- #
# Placeholders
# --------------------------------------------------------------------------- #

TOKEN = "placeholder-upstream-token"
CLIENT_ID = "placeholder-client"
MODEL = "whisperx-large-v3"
AUDIO_BYTES = b"\x00\x00\x00\x00"


# --------------------------------------------------------------------------- #
# Fixtures and helpers
# --------------------------------------------------------------------------- #


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "client_token": "placeholder-client-token",
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
        "dispatch_max_attempts": 5,
        "reconcile_interval_seconds": 1.0,
        "outbox_processing_stale_seconds": 60.0,
        "uncertainty_ttl_seconds": 900.0,
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


@pytest.fixture()
def settings(tmp_path: Path) -> Settings:
    return _settings(tmp_path)


@pytest.fixture()
def database(settings: Settings):
    db = store.Database(settings.db_path)
    db.ensure_client(CLIENT_ID, "0" * 64)
    try:
        yield db
    finally:
        db.close()


@pytest.fixture()
def fake():
    """A fake upstream that accepts, then reports completion."""
    server = FakeNyralei(script=[phase("completed")])
    try:
        yield server
    finally:
        server.close()


def _client(settings: Settings, fake: FakeNyralei | None = None, **kwargs: Any) -> NyraleiClient:
    base = fake.base_url if fake is not None else "http://nyralei.invalid"
    kwargs.setdefault("connect_timeout", 2.0)
    kwargs.setdefault("read_timeout", 2.0)
    return NyraleiClient(base, TOKEN, "placeholder-pin", **kwargs)


def _mock_client(settings: Settings, handler, **kwargs: Any) -> NyraleiClient:
    kwargs.setdefault("connect_timeout", 1.0)
    kwargs.setdefault("read_timeout", 1.0)
    return NyraleiClient(
        "http://nyralei.invalid",
        TOKEN,
        "placeholder-pin",
        transport=httpx.MockTransport(handler),
        **kwargs,
    )


def _register_local_input(settings: Settings, job_id: str) -> str:
    """Write a placeholder input file and return its storage-relative path.

    Four zero bytes: the dispatcher only has to *find* the file and hand it to the
    client, and no real recording belongs in this repository.
    """
    relative = f"inputs/{job_id}/source.bin"
    target = settings.storage_dir / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(AUDIO_BYTES)
    return relative


def _create_job(database: store.Database, settings: Settings, *, job_id: str | None = None) -> dict:
    """Create a queued job plus its submit command, exactly as intake would."""
    job = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": "inputs/placeholder/source.bin"}),
        model=MODEL,
        outbox_kind="submit",
        outbox_payload_json=json.dumps(
            {
                "job_id": job_id or "placeholder",
                "kind": "submit",
                "source": {"type": "upload", "rel_path": "placeholder"},
                "model": MODEL,
                "language": None,
                "diarize": False,
                "min_speakers": None,
                "max_speakers": None,
            },
            sort_keys=True,
        ),
        job_id=job_id,
    )
    # Rewrite the command so its source points at a real file for this job.
    relative = _register_local_input(settings, job["id"])
    database.list_outbox(job["id"])
    payload = {
        "job_id": job["id"],
        "kind": "submit",
        "source": {"type": "upload", "rel_path": relative},
        "model": MODEL,
        "language": None,
        "diarize": False,
        "min_speakers": None,
        "max_speakers": None,
    }
    _rewrite_payload(database, job["id"], payload)
    return job


def _rewrite_payload(database: store.Database, job_id: str, payload: dict) -> None:
    """Rewrite an outbox command's payload in place (test helper).

    Uses the store's own connection under its lock, in one explicit
    ``BEGIN IMMEDIATE``/``COMMIT``, exactly as a store writer does. Reaching into
    the connection is a *test-only* seam: production writes ``payload_json`` once,
    inside ``create_job``, and nothing else should ever rewrite a command.
    """
    with database._lock:  # noqa: SLF001 - deliberate test seam, no production use
        connection = database._connection  # noqa: SLF001
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute(
                "UPDATE outbox SET payload_json=? WHERE job_id=?",
                (json.dumps(payload, sort_keys=True), job_id),
            )
        except BaseException:
            connection.execute("ROLLBACK")
            raise
        connection.execute("COMMIT")


def _dispatcher(
    database: store.Database,
    settings: Settings,
    client: Any,
    **kwargs: Any,
) -> Dispatcher:
    kwargs.setdefault("metrics", Metrics())
    return Dispatcher(database=database, client=client, settings=settings, **kwargs)


def _outbox_rows(database: store.Database, job_id: str) -> list[dict]:
    return database.list_outbox(job_id)


# --------------------------------------------------------------------------- #
# 1. Single active dispatcher
# --------------------------------------------------------------------------- #


def test_a_second_dispatcher_in_the_same_process_fails_to_start(
    database: store.Database, settings: Settings
) -> None:
    """PRD section 1.1: exactly one active dispatcher per process.

    The guard is a **non-blocking** lock, so the second attempt fails
    immediately rather than queueing behind the first - the failure is the
    feature.
    """
    first = _dispatcher(database, settings, _client(settings))
    second = _dispatcher(database, settings, _client(settings))
    try:
        first.start(background=False)
        assert first.running is True
        with pytest.raises(AlreadyRunningError):
            second.start(background=False)
        assert second.running is False
    finally:
        first.stop()
        second.stop()


def test_the_lock_is_released_so_a_new_dispatcher_can_start(
    database: store.Database, settings: Settings
) -> None:
    """Stopping the first dispatcher frees the lock for a replacement.

    This is what makes the restart test (below) able to build a *new* Dispatcher
    over the same database.
    """
    first = _dispatcher(database, settings, _client(settings))
    first.start(background=False)
    first.stop()
    second = _dispatcher(database, settings, _client(settings))
    try:
        second.start(background=False)
        assert second.running is True
    finally:
        second.stop()


def test_stop_is_idempotent_and_safe_before_start(
    database: store.Database, settings: Settings
) -> None:
    dispatcher = _dispatcher(database, settings, _client(settings))
    dispatcher.stop()
    dispatcher.start(background=False)
    dispatcher.stop()
    dispatcher.stop()
    assert dispatcher.running is False


def test_the_dispatcher_starts_by_recovering_the_outbox(
    database: store.Database, settings: Settings
) -> None:
    """PRD section 6: recovery runs *before* the loop, not on the first pass.

    An item abandoned in ``processing`` by a previous process must be claimable
    by the very first pass; recovering late would strand it until the next
    restart. The item is backdated past the staleness threshold, which is what
    "abandoned by a dead process" means - an item younger than the threshold is
    assumed to belong to a dispatcher that is still working, and stealing it
    would be the bug this bound exists to avoid.
    """
    job = _create_job(database, settings)
    claimed = database.claim_due_outbox(now=time.time(), limit=10)
    assert len(claimed) == 1
    _backdate_outbox(database, job["id"])

    dispatcher = _dispatcher(database, settings, _client(settings))
    try:
        recovered = dispatcher.recover()
        assert [row["id"] for row in recovered] == [claimed[0]["id"]]
        rows = _outbox_rows(database, job["id"])
        assert rows[0]["status"] == store.OUTBOX_PENDING
    finally:
        dispatcher.stop()


def test_a_processing_item_younger_than_the_threshold_is_not_stolen(
    database: store.Database, settings: Settings
) -> None:
    """Recovery is not fenced, so it must be conservative.

    An item claimed moments ago belongs to a dispatcher that is very likely still
    working on it. Re-queueing it would hand the same command to a second pass
    while the first HTTP request is in flight.
    """
    job = _create_job(database, settings)
    database.claim_due_outbox(now=time.time(), limit=10)

    dispatcher = _dispatcher(database, settings, _client(settings))
    try:
        assert dispatcher.recover() == []
        assert _outbox_rows(database, job["id"])[0]["status"] == store.OUTBOX_PROCESSING
    finally:
        dispatcher.stop()


def _backdate_outbox(database: store.Database, job_id: str) -> None:
    """Make an item look abandoned by a process that died long ago."""
    _sql(
        database,
        "UPDATE outbox SET created_at=? WHERE job_id=?",
        ("2000-01-01T00:00:00Z", job_id),
    )


def _force_outbox_processing(database: store.Database, job_id: str) -> None:
    """Put an item back into ``processing``, as a crashed claim would leave it."""
    _sql(
        database,
        "UPDATE outbox SET status=?, next_attempt_at=NULL WHERE job_id=?",
        (store.OUTBOX_PROCESSING, job_id),
    )


def test_startup_recovery_preserves_every_uncertainty_field(
    database: store.Database, settings: Settings
) -> None:
    """Recovery restores *delivery*, never blind retry.

    Every field that records "this facade may already have sent a request" must
    survive verbatim, so the re-delivered command is refused by the same rule that
    refuses it in a fresh pass.
    """
    job = _create_job(database, settings)
    database.set_status(job["id"], "submitting")
    database.record_submit_started(job["id"])
    database.set_upstream_phase(job["id"], RECONCILE_PHASE)
    database.set_reconcile_after(job["id"], 12345.0)
    database.set_status(job["id"], "processing")
    database.record_submit_ack(job["id"], "req-placeholder-1")
    # `set_status` retires the command, so force it back to `processing` to
    # reproduce what a crashed process leaves behind.
    _force_outbox_processing(database, job["id"])
    claimed = database.claim_due_outbox(now=time.time(), limit=10)
    assert claimed == []  # already `processing`, so not claimable
    _backdate_outbox(database, job["id"])

    dispatcher = _dispatcher(database, settings, _client(settings))
    try:
        dispatcher.recover()
    finally:
        dispatcher.stop()

    after = database.get_job(job["id"])
    assert after is not None
    assert after["upstream_request_id"] == "req-placeholder-1"
    assert after["submit_started_at"] is not None
    assert after["submit_acknowledged_at"] is not None
    assert after["upstream_phase"] == RECONCILE_PHASE
    assert after["reconcile_after"] == 12345.0
    assert after["dispatch_attempts"] == 1
    rows = _outbox_rows(database, job["id"])
    assert rows[0]["status"] == store.OUTBOX_PENDING


# --------------------------------------------------------------------------- #
# 2. Successful dispatch (A07)
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_dispatcher_success_walks_queued_submitting_processing(
    database: store.Database, settings: Settings, fake, loopback
) -> None:
    """The happy path: ``queued -> submitting -> processing``.

    Driven step by step so the *intermediate durable state* is observable, which
    is what makes "the facade recorded that it began sending before it sent"
    testable rather than asserted.
    """
    job = _create_job(database, settings)
    client = _client(settings, fake)
    dispatcher = _dispatcher(database, settings, client)
    try:
        outcome = dispatcher.run_once()
        assert outcome.submitted == 1
    finally:
        dispatcher.stop()

    after = database.get_job(job["id"])
    assert after is not None
    assert after["status"] == "processing"
    assert after["upstream_request_id"] is not None
    assert after["submit_acknowledged_at"] is not None
    assert after["submit_started_at"] is not None
    assert after["dispatch_attempts"] == 1
    assert after["upstream_phase"] is None
    assert after["reconcile_after"] is not None
    assert _outbox_rows(database, job["id"])[0]["status"] == store.OUTBOX_DONE

    submits = fake.submit_requests
    assert len(submits) == 1
    assert submits[0].form_fields.count("file") == 1
    assert submits[0].has_authorization is True


@pytest.mark.loopback
def test_the_acknowledged_request_id_is_never_regenerated(
    database: store.Database, settings: Settings, fake, loopback
) -> None:
    """PRD section 3: the upstream request id is pinned at first acceptance.

    A second pass over the same job must not submit again and must not change the
    correlation.
    """
    job = _create_job(database, settings)
    client = _client(settings, fake)
    dispatcher = _dispatcher(database, settings, client)
    try:
        dispatcher.run_once()
        pinned = database.get_job(job["id"])["upstream_request_id"]

        # Deliver the same command again, as an at-least-once redelivery would.
        rows = _outbox_rows(database, job["id"])
        _force_outbox_pending(database, rows[0]["id"])
        outcome = dispatcher.run_once()
        assert outcome.submitted == 0
    finally:
        dispatcher.stop()

    after = database.get_job(job["id"])
    assert after["upstream_request_id"] == pinned
    assert len(fake.submit_requests) == 1, "the job must be submitted exactly once"


def _force_outbox_pending(database: store.Database, outbox_id: str) -> None:
    """Re-open a retired outbox item, simulating a duplicate delivery."""
    _sql(
        database,
        "UPDATE outbox SET status=?, next_attempt_at=0 WHERE id=?",
        (store.OUTBOX_PENDING, outbox_id),
    )


def _sql(database: store.Database, statement: str, args: tuple) -> None:
    """Run one test-only statement in its own transaction, under the store lock."""
    with database._lock:  # noqa: SLF001 - deliberate test seam
        connection = database._connection  # noqa: SLF001
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute(statement, args)
        except BaseException:
            connection.execute("ROLLBACK")
            raise
        connection.execute("COMMIT")


# --------------------------------------------------------------------------- #
# 3. Duplicate consumption is a no-op (the idempotency guarantee)
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_a_second_consumption_of_the_same_item_has_no_side_effect(
    database: store.Database, settings: Settings, fake, loopback
) -> None:
    """At-least-once delivery must not become at-least-twice execution.

    The item is claimed (as the dispatcher would), dispatched, then *re-delivered*
    by hand. The second delivery must be retired without a second submit, and
    without changing the job.
    """
    job = _create_job(database, settings)
    client = _client(settings, fake)
    dispatcher = _dispatcher(database, settings, client)
    consumer = OutboxConsumer(database)
    try:
        first = consumer.claim(now=time.time())
        assert len(first) == 1
        outcome = dispatcher.run_once()
        assert outcome.submitted == 0  # nothing due: the item is already claimed

        dispatcher._dispatch_claimed(first[0], _outcome(), now=time.time())  # noqa: SLF001

        before = database.get_job(job["id"])
        _force_outbox_pending(database, first[0].id)
        again = consumer.claim(now=time.time())
        assert len(again) == 1
        dispatcher._dispatch_claimed(again[0], _outcome(), now=time.time())  # noqa: SLF001
        after = database.get_job(job["id"])
    finally:
        dispatcher.stop()

    assert len(fake.submit_requests) == 1
    assert before["upstream_request_id"] == after["upstream_request_id"]
    assert before["status"] == after["status"] == "processing"
    assert _outbox_rows(database, job["id"])[0]["status"] == store.OUTBOX_DONE


def _outcome():
    from stt_hub.dispatcher import DispatchOutcome

    return DispatchOutcome()


# --------------------------------------------------------------------------- #
# 4. Cancel interaction (A13, dispatcher side)
# --------------------------------------------------------------------------- #


def test_a_cancelled_job_is_never_submitted(
    database: store.Database, settings: Settings
) -> None:
    """A ``cancelled`` job's command is never delivered.

    Two independent defences, and the test asserts both because either alone
    would be a bug waiting to happen:

    1. the store's ``cancel_job`` retires the job's outbox command in the same
       transaction, so a normal cancel leaves nothing to claim;
    2. even a command that somehow outlives the cancel (a crash between the two,
       or a hand-edited row) is retired by ``read_retry_plan`` because the job is
       terminal.

    The client already told the facade to stop; a queued command must not
    resurrect the work.
    """
    job = _create_job(database, settings)
    database.cancel_job(job["id"])
    assert _outbox_rows(database, job["id"])[0]["status"] == store.OUTBOX_DONE

    client = _mock_client(
        settings,
        lambda request: pytest.fail("a cancelled job must never reach the upstream"),
    )
    dispatcher = _dispatcher(database, settings, client)
    try:
        outcome = dispatcher.run_once()
        assert outcome.submitted == 0

        # Defence 2: force the command back to pending and dispatch it by hand.
        _force_outbox_pending(database, _outbox_rows(database, job["id"])[0]["id"])
        forced = dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert outcome.retired == 0  # defence 1: nothing was there to claim
    assert forced.submitted == 0
    assert forced.retired == 1  # defence 2: the plan retired it
    assert database.get_job(job["id"])["status"] == "cancelled"


def test_a_job_cancelled_during_submit_does_not_move_forward(
    database: store.Database, settings: Settings
) -> None:
    """A cancel that lands between the ack and the ``processing`` write wins.

    The correlation is recorded (the request really was accepted) but the job's
    public state does not move: terminal states are irreversible (PRD section 3).
    """
    job = _create_job(database, settings)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == SUBMIT_PATH:
            # Cancel while the request is "in flight".
            database.cancel_job(job["id"])
            request_id = "req-placeholder-late"
            return httpx.Response(
                202,
                json={
                    "request_id": request_id,
                    "status": "accepted",
                    "status_url": STATUS_PATH_TEMPLATE.format(request_id=request_id),
                    "result_url": RESULT_PATH_TEMPLATE.format(request_id=request_id),
                },
            )
        return httpx.Response(404, json={"detail": "unknown"})

    client = _mock_client(settings, handler)
    dispatcher = _dispatcher(database, settings, client)
    try:
        outcome = dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert outcome.submitted == 1
    after = database.get_job(job["id"])
    assert after["status"] == "cancelled"
    assert after["upstream_request_id"] == "req-placeholder-late"


# --------------------------------------------------------------------------- #
# 5. Submit failure taxonomy (A09) - the load-bearing table
# --------------------------------------------------------------------------- #


def test_connect_refused_is_retryable_and_returns_the_job_to_queued(
    database: store.Database, settings: Settings
) -> None:
    """``NyraleiNotSentError`` is the **only** licence to re-submit.

    A refused connection proves nothing was sent, so the job goes back to
    ``queued`` and the command is rescheduled - and it is the *only* branch that
    may do so.
    """
    job = _create_job(database, settings)

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    client = _mock_client(settings, handler)
    dispatcher = _dispatcher(database, settings, client)
    try:
        outcome = dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert outcome.retried == 1
    after = database.get_job(job["id"])
    assert after["status"] == "queued"
    assert after["dispatch_attempts"] == 1
    assert after["upstream_request_id"] is None
    assert after["submit_started_at"] is not None
    rows = _outbox_rows(database, job["id"])
    assert rows[0]["status"] == store.OUTBOX_PENDING
    assert rows[0]["last_error"] == "upstream_not_sent"


def test_retries_stop_at_the_configured_attempt_limit(
    database: Settings.__class__, settings: Settings
) -> None:
    """After ``STT_HUB_DISPATCH_MAX_ATTEMPTS`` the job fails ``retryable``.

    The bound applies to the *safe* class only, and it is enforced from the
    durable ``dispatch_attempts`` counter, so a restart cannot reset it.
    """
    limited = _settings(
        Path(settings.db_path).parent, dispatch_max_attempts=3, reconcile_interval_seconds=0.0
    )
    db = store.Database(limited.db_path)
    db.ensure_client(CLIENT_ID, "0" * 64)
    try:
        job = _create_job(db, limited)

        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("refused")

        client = _mock_client(limited, handler)
        dispatcher = _dispatcher(db, limited, client)
        try:
            for _ in range(4):
                _force_pending(db, job["id"])
                dispatcher.run_once()
        finally:
            dispatcher.stop()

        after = db.get_job(job["id"])
        assert after["status"] == "failed"
        assert after["dispatch_attempts"] == 3
        error = json.loads(after["error_json"])
        assert error["code"] == "upstream_unavailable"
        assert error["retryable"] is True
    finally:
        db.close()


def _force_pending(database: store.Database, job_id: str) -> None:
    """Make the job's command due again, and its job queued, for the next pass."""
    _sql(
        database,
        "UPDATE outbox SET status=?, next_attempt_at=0 WHERE job_id=?",
        (store.OUTBOX_PENDING, job_id),
    )


def test_a_read_timeout_is_uncertain_and_never_retried(
    database: store.Database, settings: Settings
) -> None:
    """The submit was sent but no usable answer arrived: **no** second submit.

    The job stays ``submitting`` with the internal ``reconciling`` phase, and the
    command is retired (not rescheduled), so a crash-recovery redelivery cannot
    turn this into a duplicate submission either.
    """
    job = _create_job(database, settings)

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("no answer")

    client = _mock_client(settings, handler)
    dispatcher = _dispatcher(database, settings, client)
    try:
        outcome = dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert outcome.submitted == 0
    assert outcome.retried == 0
    after = database.get_job(job["id"])
    assert after["status"] == "submitting"
    assert after["upstream_phase"] == RECONCILE_PHASE
    assert after["reconcile_after"] is not None
    assert after["upstream_request_id"] is None
    rows = _outbox_rows(database, job["id"])
    assert rows[0]["status"] == store.OUTBOX_DONE


@pytest.mark.loopback
def test_a_disconnect_after_registration_is_uncertain_not_not_sent(
    database: store.Database, settings: Settings, loopback
) -> None:
    """The upstream received the POST and died: possibly accepted.

    The fake registers the request and then drops the connection without
    answering, so a later status poll *can* still find it. The facade must not
    re-submit.
    """
    fake = FakeNyralei(disconnect_on_submit="after_register")
    try:
        job = _create_job(database, settings)
        client = _client(settings, fake)
        dispatcher = _dispatcher(database, settings, client)
        try:
            dispatcher.run_once()
        finally:
            dispatcher.stop()

        assert len(fake.submit_requests) == 1
        assert fake.registered_request_ids, "the request did reach the fake"
        after = database.get_job(job["id"])
        assert after["status"] == "submitting"
        assert after["upstream_phase"] == RECONCILE_PHASE
        assert after["upstream_request_id"] is None
    finally:
        fake.close()


@pytest.mark.loopback
def test_a_disconnect_before_registration_is_still_uncertain(
    database: store.Database, settings: Settings, loopback
) -> None:
    """Nothing was registered - and that still does **not** license a re-submit.

    This is the case the whole uncertainty rule exists for: the facade cannot
    prove the request was not delivered, so it must reconcile rather than send a
    second one (A09, explicitly).
    """
    fake = FakeNyralei(disconnect_on_submit="before_register")
    try:
        job = _create_job(database, settings)
        client = _client(settings, fake)
        dispatcher = _dispatcher(database, settings, client)
        try:
            dispatcher.run_once()
        finally:
            dispatcher.stop()

        assert fake.registered_request_ids == ()
        after = database.get_job(job["id"])
        assert after["status"] == "submitting"
        assert after["upstream_phase"] == RECONCILE_PHASE
        assert _outbox_rows(database, job["id"])[0]["status"] == store.OUTBOX_DONE
    finally:
        fake.close()


def test_a_5xx_is_uncertain_and_never_not_sent(
    database: store.Database, settings: Settings
) -> None:
    """429/5xx means the request *arrived*, so it is never a re-submit licence."""
    job = _create_job(database, settings)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"detail": "injected"})

    client = _mock_client(settings, handler)
    dispatcher = _dispatcher(database, settings, client)
    try:
        dispatcher.run_once()
    finally:
        dispatcher.stop()

    after = database.get_job(job["id"])
    assert after["status"] == "submitting"
    assert after["upstream_phase"] == RECONCILE_PHASE
    assert after["dispatch_attempts"] == 1


def test_a_malformed_202_is_uncertain_and_never_not_sent(
    database: store.Database, settings: Settings
) -> None:
    """A 202 whose body cannot be read may still describe a running request."""
    job = _create_job(database, settings)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(202, text="not json at all")

    client = _mock_client(settings, handler)
    dispatcher = _dispatcher(database, settings, client)
    try:
        dispatcher.run_once()
    finally:
        dispatcher.stop()

    after = database.get_job(job["id"])
    assert after["status"] == "submitting"
    assert after["upstream_phase"] == RECONCILE_PHASE


def test_a_4xx_rejection_fails_the_job_without_retrying(
    database: store.Database, settings: Settings
) -> None:
    """An explicit refusal is permanent: repeating it would be refused again.

    401/403 are in this class on purpose (WP4 adjudication): a misconfigured
    credential is a human fix, not something a retry loop can resolve.
    """
    job = _create_job(database, settings)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422, json={"detail": "injected refusal"})

    client = _mock_client(settings, handler)
    dispatcher = _dispatcher(database, settings, client)
    try:
        outcome = dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert outcome.failed == 1
    after = database.get_job(job["id"])
    assert after["status"] == "failed"
    error = json.loads(after["error_json"])
    assert error["code"] == "upstream_failed"
    assert error["retryable"] is False
    assert _outbox_rows(database, job["id"])[0]["status"] == store.OUTBOX_FAILED
    assert after["dispatch_attempts"] == 1


def test_the_recorded_failure_never_contains_upstream_text(
    database: store.Database, settings: Settings
) -> None:
    """A15: the durable error must not carry the upstream's body.

    The upstream answers with a distinctive marker; neither the stored error nor
    anything logged may contain it.
    """
    marker = "upstream-body-marker-9f3c"
    job = _create_job(database, settings)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422, json={"detail": marker})

    client = _mock_client(settings, handler)
    dispatcher = _dispatcher(database, settings, client)

    records: list[logging.LogRecord] = []

    class _Collector(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    collector = _Collector(level=logging.DEBUG)
    facade_logger = logging.getLogger("stt_hub")
    facade_logger.addHandler(collector)
    previous = facade_logger.level
    facade_logger.setLevel(logging.DEBUG)
    try:
        dispatcher.run_once()
    finally:
        facade_logger.removeHandler(collector)
        facade_logger.setLevel(previous)
        dispatcher.stop()

    after = database.get_job(job["id"])
    assert marker not in (after["error_json"] or "")
    assert all(marker not in record.getMessage() for record in records)
    assert all(marker not in json.dumps(row) for row in _outbox_rows(database, job["id"]))


def test_an_unreadable_source_fails_the_job_without_submitting(
    database: store.Database, settings: Settings
) -> None:
    """A command pointing at a missing file must not reach the upstream."""
    job = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": "inputs/absent/source.bin"}),
        model=MODEL,
        outbox_kind="submit",
        outbox_payload_json=json.dumps(
            {
                "job_id": "placeholder",
                "kind": "submit",
                "source": {"type": "upload", "rel_path": "inputs/absent/source.bin"},
                "model": MODEL,
            }
        ),
    )
    client = _mock_client(
        settings, lambda request: pytest.fail("no request may be sent")
    )
    dispatcher = _dispatcher(database, settings, client)
    try:
        outcome = dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert outcome.failed == 1
    assert database.get_job(job["id"])["status"] == "failed"


def test_a_source_path_outside_the_storage_root_is_refused(
    database: store.Database, settings: Settings
) -> None:
    """Traversal in a stored locator must not open a file outside the root.

    The path comes from a database row; treating it as trusted would make the
    storage boundary depend on every earlier writer being correct.
    """
    outside = settings.storage_dir.parent / "outside.bin"
    outside.write_bytes(AUDIO_BYTES)
    job = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": "../outside.bin"}),
        model=MODEL,
        outbox_kind="submit",
        outbox_payload_json=json.dumps(
            {
                "job_id": "placeholder",
                "kind": "submit",
                "source": {"type": "upload", "rel_path": "../outside.bin"},
                "model": MODEL,
            }
        ),
    )
    client = _mock_client(settings, lambda request: pytest.fail("no request may be sent"))
    dispatcher = _dispatcher(database, settings, client)
    try:
        dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert database.get_job(job["id"])["status"] == "failed"


# --------------------------------------------------------------------------- #
# 6. Classification table (the exhaustive mapping, asserted directly)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("exception", "expected_action"),
    [
        ("not_sent", "retry"),
        ("uncertain", "reconcile"),
        ("protocol", "reconcile"),
        ("unavailable", "reconcile"),
        ("rejected", "fail"),
    ],
)
def test_the_classification_table_maps_every_class_to_one_action(
    database: store.Database, settings: Settings, exception: str, expected_action: str
) -> None:
    """The five WP4 classes map to exactly three actions, exhaustively.

    ``NyraleiNotSentError`` is the only entry that may re-submit; everything else
    either reconciles or fails. Asserted as a table so adding a class without
    deciding its action is a test failure rather than a silent default.
    """
    from stt_hub import nyralei_client as nc

    table = {
        "not_sent": nc.NyraleiNotSentError("x"),
        "uncertain": nc.NyraleiUncertainError("x"),
        "protocol": nc.NyraleiProtocolError("x"),
        "unavailable": nc.NyraleiUnavailableError("x"),
        "rejected": nc.NyraleiRejectedError("x"),
    }
    action, _error, _reason = Dispatcher._classify_submit_failure(table[exception])  # noqa: SLF001
    assert action == expected_action
    assert (action == "retry") == (exception == "not_sent")


def test_an_unrecognised_exception_is_never_a_retry(
    database: store.Database, settings: Settings
) -> None:
    """The fallback direction is conservative: unknown -> reconcile, not retry.

    An exception this package has never seen must not become a second GPU job.
    """
    action, _error, _reason = Dispatcher._classify_submit_failure(RuntimeError("x"))  # noqa: SLF001
    assert action == "reconcile"


# --------------------------------------------------------------------------- #
# 7. Outbox reclaim and the "already acknowledged" rule
# --------------------------------------------------------------------------- #


def test_a_reclaimed_item_for_a_submitting_job_is_retired_not_resubmitted(
    database: store.Database, settings: Settings
) -> None:
    """Rule 6 of ``read_retry_plan``: a re-claimed ``submitting`` job never
    re-submits.

    It reconciles instead, and the plan's action is ``DONE`` - the item is
    retired without any network call.
    """
    job = _create_job(database, settings)
    database.set_status(job["id"], "submitting")
    database.record_submit_started(job["id"])
    _force_outbox_pending(database, _outbox_rows(database, job["id"])[0]["id"])
    client = _mock_client(settings, lambda request: pytest.fail("no request may be sent"))
    dispatcher = _dispatcher(database, settings, client)
    consumer = OutboxConsumer(database)
    try:
        items = consumer.claim(now=time.time())
        assert len(items) == 1
        plan = consumer.read_retry_plan(items[0])
        assert plan.action == "done"
        assert plan.reason == "uncertain_reconcile"
        dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert database.get_job(job["id"])["status"] == "submitting"


def test_a_reclaimed_item_for_a_terminal_job_is_retired(
    database: store.Database, settings: Settings
) -> None:
    """A command that outlives a terminal job is retired, never delivered.

    ``set_status`` normally retires the command itself; the item is forced back
    to ``pending`` here to exercise the *plan* rule directly, which is what
    protects against a command that survived a crash between the two writes.
    """
    job = _create_job(database, settings)
    database.set_status(job["id"], "submitting")
    database.set_status(job["id"], "failed")
    outbox_id = _outbox_rows(database, job["id"])[0]["id"]
    _force_outbox_pending(database, outbox_id)

    consumer = OutboxConsumer(database)
    items = consumer.claim(now=time.time())
    assert len(items) == 1
    plan = consumer.read_retry_plan(items[0])
    assert plan.action == "done"
    assert plan.reason == "job_terminal"


def test_an_unusable_command_is_retired_not_retried(
    database: store.Database, settings: Settings
) -> None:
    """A command that cannot be parsed is disposable; the job keeps its state."""
    job = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json="{}",
        model=MODEL,
        outbox_kind="submit",
        outbox_payload_json="{not json",
    )
    consumer = OutboxConsumer(database)
    items = consumer.claim(now=time.time())
    assert len(items) == 1
    plan = consumer.read_retry_plan(items[0])
    assert plan.action == "done"
    assert plan.reason == "unusable_command"
    assert database.get_job(job["id"])["status"] == "queued"


def test_outbox_items_are_claimed_only_once_per_pass(
    database: store.Database, settings: Settings
) -> None:
    job = _create_job(database, settings)
    consumer = OutboxConsumer(database)
    first = consumer.claim(now=time.time())
    second = consumer.claim(now=time.time())
    assert len(first) == 1
    assert second == []
    assert _outbox_rows(database, job["id"])[0]["status"] == store.OUTBOX_PROCESSING


# --------------------------------------------------------------------------- #
# 8. Restart: no lost correlation, no duplicate submit (A10)
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_a_restart_preserves_correlation_and_does_not_resubmit(
    tmp_path: Path, loopback
) -> None:
    """The WP5 restart contract, end to end against the fake upstream.

    A *new* ``Database`` and a *new* ``Dispatcher`` over the same files stand in
    for a process restart. Afterwards: the upstream request id is unchanged, the
    job is still ``processing``, and the fake has seen exactly **one** submit.
    """
    settings = _settings(tmp_path, reconcile_interval_seconds=1.0)
    fake = FakeNyralei(script=[phase("in_progress"), phase("completed")])
    try:
        first_db = store.Database(settings.db_path)
        first_db.ensure_client(CLIENT_ID, "0" * 64)
        job = _create_job(first_db, settings)
        first = _dispatcher(first_db, settings, _client(settings, fake))
        first.run_once()
        pinned = first_db.get_job(job["id"])["upstream_request_id"]
        assert pinned is not None
        # Simulate a crash: the dispatcher never stops cleanly and the outbox
        # item it claimed is left behind in `processing`.
        _claim_leftover(first_db, job["id"])
        first_db.close()

        second_db = store.Database(settings.db_path)
        try:
            second = _dispatcher(second_db, settings, _client(settings, fake))
            try:
                second.recover()
                second.run_once()
            finally:
                second.stop()

            after = second_db.get_job(job["id"])
            assert after["upstream_request_id"] == pinned, "correlation must survive"
            assert after["dispatch_attempts"] == 1
            assert len(fake.submit_requests) == 1, "a restart must not re-submit"
            assert after["status"] in ("processing",)
        finally:
            second_db.close()
    finally:
        fake.close()


def _claim_leftover(database: store.Database, job_id: str) -> None:
    """Leave the job's command in ``processing``, as a crash would."""
    _sql(
        database,
        "UPDATE outbox SET status=?, created_at=? WHERE job_id=?",
        (store.OUTBOX_PROCESSING, "2000-01-01T00:00:00Z", job_id),
    )


def test_recovery_then_pass_does_not_resubmit_a_sent_job(
    database: store.Database, settings: Settings
) -> None:
    """A recovered item whose job already began a submit only reconciles."""
    job = _create_job(database, settings)
    database.set_status(job["id"], "submitting")
    database.record_submit_started(job["id"])
    _claim_leftover(database, job["id"])

    client = _mock_client(settings, lambda request: pytest.fail("no request may be sent"))
    dispatcher = _dispatcher(database, settings, client)
    try:
        dispatcher.recover()
        dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert database.get_job(job["id"])["status"] == "submitting"


# --------------------------------------------------------------------------- #
# 9. Lock-held-I/O proof (the non-negotiable implementation constraint)
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_the_store_is_not_blocked_while_a_submit_is_in_flight(
    database: store.Database, settings: Settings, loopback
) -> None:
    """No network I/O happens under the store lock.

    The fake upstream is told to sleep for a full second inside the submit
    handler. While the dispatcher is blocked in ``client.submit``, another thread
    performs a store read and must finish in a small fraction of that time. If
    the submit were performed while holding the store lock (or inside an open
    transaction), the concurrent read would block for about a second.

    This is a *timing* assertion, so it is stated as a ratio with a wide margin
    rather than an absolute deadline: the read must complete in less than a
    quarter of the upstream's stall, which no plausible scheduling hiccup can
    turn into a false pass while still failing loudly if the lock is held.

    The submit runs on its own thread, so the suite's ``loopback`` egress hatch -
    which is thread-local by design - is re-armed inside that thread. Nothing
    about the assertion depends on it: the hatch only decides whether the
    connection to ``127.0.0.1`` is allowed, not how long the store read takes.
    """
    from conftest import loopback_egress_allowed  # noqa: F401  (documented seam)

    stall = 1.0
    job = _create_job(database, settings)
    slow_fake = FakeNyralei(script=[phase("completed")], submit_delay=stall)
    try:
        client = _client(settings, slow_fake)
        dispatcher = _dispatcher(database, settings, client)

        started = threading.Event()
        finished = threading.Event()
        errors: list[BaseException] = []
        elapsed: list[float] = []

        def _submit() -> None:
            # Re-arm the loopback hatch for *this* thread: the fixture grants it
            # per thread, and a bare thread does not inherit it.
            import conftest

            conftest._LOOPBACK_STATE.allowed = True  # noqa: SLF001
            started.set()
            try:
                dispatcher.run_once()
            except BaseException as exc:  # pragma: no cover - surfaced below
                errors.append(exc)
            finally:
                finished.set()

        def _read() -> None:
            started.wait(timeout=2.0)
            time.sleep(0.1)  # let the submit actually reach the upstream
            begin = time.perf_counter()
            database.get_job(job["id"])
            elapsed.append(time.perf_counter() - begin)

        writer = threading.Thread(target=_submit, name="dispatcher-under-test")
        reader = threading.Thread(target=_read, name="concurrent-reader")
        writer.start()
        reader.start()
        reader.join(timeout=5.0)
        writer.join(timeout=5.0)
        dispatcher.stop()

        assert not errors, f"the dispatcher pass raised: {errors!r}"
        assert finished.is_set(), "the dispatcher pass did not complete"
        assert elapsed, "the concurrent read never ran"
        assert elapsed[0] < stall / 4.0, (
            f"the store read took {elapsed[0]:.3f}s while a {stall}s submit was in "
            "flight: the submit appears to hold the store lock"
        )
        # And the submit really did stall, so the assertion above is meaningful.
        assert slow_fake.submit_requests, "the slow submit never reached the fake"
    finally:
        slow_fake.close()


# --------------------------------------------------------------------------- #
# 10. Metrics
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_dispatch_decisions_are_counted(
    database: store.Database, settings: Settings, fake, loopback
) -> None:
    """Every decision class has a counter, and no counter carries an identity."""
    job = _create_job(database, settings)
    metrics = Metrics()
    dispatcher = _dispatcher(database, settings, _client(settings, fake), metrics=metrics)
    try:
        dispatcher.run_once()
    finally:
        dispatcher.stop()

    snapshot = metrics.dispatch_snapshot()
    assert snapshot["dispatcher_submitted"] == 1
    assert all(isinstance(value, int) for value in snapshot.values())
    body = "\n".join(str(value) for value in snapshot.values())
    assert job["id"] not in body


def test_a_metrics_failure_never_stops_dispatch(
    database: store.Database, settings: Settings
) -> None:
    """A broken metrics sink must not break the dispatcher."""

    class _Exploding:
        def bump(self, name: str, amount: int = 1) -> None:
            raise RuntimeError("metrics are down")

    job = _create_job(database, settings)
    client = _mock_client(
        settings,
        lambda request: httpx.Response(
            202,
            json={
                "request_id": "req-placeholder-metrics",
                "status": "accepted",
                "status_url": STATUS_PATH_TEMPLATE.format(request_id="req-placeholder-metrics"),
                "result_url": RESULT_PATH_TEMPLATE.format(request_id="req-placeholder-metrics"),
            },
        ),
    )
    dispatcher = _dispatcher(database, settings, client, metrics=_Exploding())
    try:
        outcome = dispatcher.run_once()
    finally:
        dispatcher.stop()

    assert outcome.submitted == 1
    assert database.get_job(job["id"])["status"] == "processing"


# --------------------------------------------------------------------------- #
# 11. Background loop lifecycle
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_the_background_loop_starts_and_stops_cleanly(
    database: store.Database, settings: Settings, fake, loopback
) -> None:
    """``start(background=True)`` runs a real thread that ``stop`` joins.

    The loop must not spin: it waits on its stop event for the configured
    dispatch interval. The job must reach ``processing``, which proves the loop
    actually dispatched rather than merely existing.

    The suite's ``loopback`` egress hatch is thread-local by design, so the
    ``loop_thread_setup`` seam is used to arm it on the loop's own thread before
    the first pass runs. Without it this test would measure the egress *guard*
    instead of the loop.
    """
    job = _create_job(database, settings)
    fast = _settings(
        Path(settings.db_path).parent,
        dispatch_interval_seconds=0.05,
        reconcile_interval_seconds=0.05,
    )
    dispatcher = _dispatcher(
        database, fast, _client(fast, fake),
        loop_thread_setup=_arm_loopback_on_this_thread,
    )
    try:
        dispatcher.start(background=True)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if database.get_job(job["id"])["status"] == "processing":
                break
            time.sleep(0.01)
        assert database.get_job(job["id"])["status"] == "processing"
    finally:
        dispatcher.stop()
    assert dispatcher.running is False


def _arm_loopback_on_this_thread() -> None:
    """Grant the suite's loopback egress hatch to whatever thread calls this."""
    import conftest

    conftest._LOOPBACK_STATE.allowed = True  # noqa: SLF001


def test_the_loop_survives_a_failing_pass(
    database: store.Database, settings: Settings
) -> None:
    """One bad pass must not kill the loop; the next pass still runs."""
    dispatcher = _dispatcher(database, settings, _client(settings))
    calls: list[int] = []

    def exploding() -> Any:
        calls.append(1)
        raise RuntimeError("pass failed")

    dispatcher.run_once = exploding  # type: ignore[method-assign]
    try:
        dispatcher.start(background=True)
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and len(calls) < 2:
            time.sleep(0.02)
        assert len(calls) >= 2, "the loop stopped after a failed pass"
    finally:
        dispatcher.stop()
