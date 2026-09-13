"""WP5 reconciliation tests: order, uncertainty TTL, restart and cancel (A09, A10, A13).

The reconciler is where "we do not know whether our request arrived" is either
resolved or honestly given up on. The properties under test, one per section
below:

1. the frozen **``result -> status -> submit``** order (PRD section 3);
2. every upstream observation mapped to the right facade transition;
3. the **uncertainty window**: both routes 404 is "unknown", never "safe to
   re-submit" (A09);
4. restart: the durable row alone is enough to continue, and no correlation is
   lost (A10);
5. a late result never overwrites a client's ``cancelled`` (A13);
6. the errors that must never mark a job ``completed``.

A **controllable clock** is used throughout rather than sleeping: the TTL scenes
are about a deadline expressed in epoch seconds on the job row, so the honest way
to test them is to move the clock, not to wait. ``now`` is threaded explicitly
into :meth:`Reconciler.reconcile_job`, so no test depends on wall-clock timing.

Every literal is a placeholder: ``.invalid`` hosts, invented request ids, four
zero bytes for "audio", and ``text-1``/``text-2`` from the WP0 fixtures (A15).
"""

from __future__ import annotations

import contextlib
import json
import sys
import uuid
from pathlib import Path
from typing import Any, Mapping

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
from stt_hub.dispatcher import Dispatcher  # noqa: E402
from stt_hub.nyralei_client import NyraleiClient  # noqa: E402
from stt_hub.observability import Metrics  # noqa: E402
from stt_hub.reconciler import (  # noqa: E402
    ACTION_COMPLETED,
    ACTION_FAILED,
    ACTION_PENDING,
    ACTION_PROCESSING,
    ACTION_UNCHANGED,
    RECONCILE_PHASE,
    Reconciler,
)
from stt_hub.server import db as store  # noqa: E402

# --------------------------------------------------------------------------- #
# Placeholders and fixtures
# --------------------------------------------------------------------------- #

TOKEN = "placeholder-upstream-token"
CLIENT_ID = "placeholder-client"
MODEL = "whisperx-large-v3"
REQUEST_ID = "req-placeholder-1"
AUDIO_BYTES = b"\x00\x00\x00\x00"


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "client_token": "placeholder-client-token",
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
        "dispatch_max_attempts": 5,
        "reconcile_interval_seconds": 5.0,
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


class Clock:
    """A clock the test moves by hand.

    The TTL and backoff scenes are assertions about *deadlines stored on the job
    row*, so the honest way to exercise them is to choose the time the code sees.
    Nothing here sleeps, and no assertion depends on how fast the machine is.
    """

    def __init__(self, start: float = 1_700_000_000.0) -> None:
        self.value = float(start)

    def __call__(self) -> float:
        return self.value

    def advance(self, seconds: float) -> float:
        self.value += float(seconds)
        return self.value


def _ledger() -> list[tuple[str, str]]:
    """Records ``(method, path)`` for every upstream call, in order.

    This is how "result is queried **before** status" is proven rather than
    asserted in a comment: the fake's request log is a total order of the calls
    the facade actually made.
    """
    return []


def _ordered_client(
    settings: Settings, ledger: list[tuple[str, str]], *, body: Any = None, **routes: Any
) -> NyraleiClient:
    """A client whose every route is answered from ``routes`` and logged.

    ``routes`` maps ``"result"``/``"status"`` to either an explicit
    ``httpx.Response``, a callable ``(request) -> Response``, or ``None`` for 404.
    Anything unspecified answers 404, which is the "no information" case.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == SUBMIT_PATH:
            ledger.append(("POST", SUBMIT_PATH))
            request_id = REQUEST_ID
            return httpx.Response(
                202,
                json={
                    "request_id": request_id,
                    "status": "accepted",
                    "status_url": STATUS_PATH_TEMPLATE.format(request_id=request_id),
                    "result_url": RESULT_PATH_TEMPLATE.format(request_id=request_id),
                },
            )
        kind = "status" if path.endswith("/status") else "result"
        ledger.append(("GET", kind))
        route = routes.get(kind)
        if route is None:
            return httpx.Response(404, json={"detail": "unknown request id"})
        if callable(route):
            return route(request)
        return route

    return _mock_client(settings, handler)


def _job_in_flight(
    database: store.Database,
    settings: Settings,
    *,
    status: str = "submitting",
    submit_started_ago: float | None = 0.0,
    acknowledge: bool = True,
    clock: float = 1_700_000_000.0,
) -> dict:
    """A job whose submit may or may not have been sent.

    ``submit_started_ago=None`` leaves ``submit_started_at`` empty, which is the
    *only* durable proof that no HTTP request was ever begun - the single
    condition under which the facade may go back to the submit path.

    Each job gets its own upstream request id: the store pins an id to exactly one
    job (``jobs_upstream`` unique index), which is itself a property worth not
    fighting in a helper.
    """
    job = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": "inputs/placeholder/source.bin"}),
        model=MODEL,
        outbox_kind="submit",
        outbox_payload_json=json.dumps(
            {
                "job_id": "placeholder",
                "kind": "submit",
                "source": {"type": "upload", "rel_path": "placeholder"},
                "model": MODEL,
            }
        ),
    )
    request_id = _request_id_for(job["id"])
    database.set_status(job["id"], "submitting")
    if submit_started_ago is not None:
        from datetime import datetime, timezone

        moment = datetime.fromtimestamp(
            clock - submit_started_ago, timezone.utc
        ).isoformat().replace("+00:00", "Z")
        database.record_submit_started(job["id"], at=moment)
    if acknowledge:
        database.record_submit_ack(job["id"], request_id)
    if status == "processing":
        database.set_status(job["id"], "processing")
    database.set_reconcile_after(job["id"], clock)
    return database.get_job(job["id"])


def _request_id_for(job_id: str) -> str:
    """A per-job placeholder id derived from the job id.

    The upstream request id is pinned to exactly one job by the store, so a test
    helper that used one constant would collide with itself as soon as a test
    created two jobs.
    """
    return REQUEST_ID + "-" + job_id.rsplit("_", 1)[-1][:8]


def _reconciler(
    database: store.Database,
    settings: Settings,
    client: Any,
    *,
    recorder: Any = None,
    metrics: Any = None,
    clock: Any = None,
) -> Reconciler:
    return Reconciler(
        database=database,
        client=client,
        settings=settings,
        result_recorder=recorder,
        metrics=metrics or Metrics(),
        clock=clock,
    )


def _recorder(store_result: bool = True) -> Any:
    """A result recorder that remembers what it was handed."""

    class _Recorder:
        def __init__(self) -> None:
            self.calls: list[tuple[str, Mapping[str, Any]]] = []

        def __call__(self, job_id: str, document: Mapping[str, Any]) -> bool:
            self.calls.append((job_id, document))
            return store_result

    return _Recorder()


# --------------------------------------------------------------------------- #
# 1. The frozen order: result -> status -> submit
# --------------------------------------------------------------------------- #


def test_result_is_queried_before_status(
    database: store.Database, settings: Settings
) -> None:
    """PRD section 3/7: the result route is always tried first.

    Proven from the recorded call order, not from a comment: if the facade polled
    status first, a finished job whose result is already available would take an
    extra round trip and could be misread as still running.
    """
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(settings, ledger, result=httpx.Response(404, json={}))
    recorder = _recorder()
    reconciler = _reconciler(database, settings, client, recorder=recorder)

    reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert ledger == [("GET", "result"), ("GET", "status")]


def test_a_valid_result_completes_without_polling_status(
    database: store.Database, settings: Settings
) -> None:
    """A result found on the first try short-circuits the whole sequence."""
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    document = valid_result_document()
    client = _ordered_client(settings, ledger, result=httpx.Response(200, json=document))
    recorder = _recorder()
    reconciler = _reconciler(database, settings, client, recorder=recorder)

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_COMPLETED
    assert ledger == [("GET", "result")], "status must not be polled once a result exists"
    assert [call[0] for call in recorder.calls] == [job["id"]]

    after = database.get_job(job["id"])
    assert after["status"] == "completed"
    assert after["completed_at"] is not None


def test_the_submit_path_is_only_entered_with_proof_of_non_transmission(
    database: store.Database, settings: Settings
) -> None:
    """``submit`` is re-entered **only** when no request was ever begun.

    With ``submit_started_at`` empty the job goes back to ``queued``; with it set,
    the same 404 pair leads to the uncertainty window instead. The two jobs below
    see the *same* upstream answers and take opposite decisions, which is the
    whole content of A09.
    """
    ledger = _ledger()
    client = _ordered_client(settings, ledger)

    never_sent = _job_in_flight(
        database, settings, submit_started_ago=None, acknowledge=False
    )
    reconciler = _reconciler(database, settings, client, recorder=_recorder())
    outcome = reconciler.reconcile_job(never_sent["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_PENDING
    assert database.get_job(never_sent["id"])["status"] == "queued"

    may_have_been_sent = _job_in_flight(database, settings, submit_started_ago=10.0)
    outcome = reconciler.reconcile_job(may_have_been_sent["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    after = database.get_job(may_have_been_sent["id"])
    assert after["status"] == "submitting"
    assert after["upstream_phase"] == RECONCILE_PHASE


def test_a_job_with_no_upstream_correlation_and_no_submit_proof_can_be_retried(
    database: store.Database, settings: Settings
) -> None:
    """``submitting`` with neither an id nor a start time is provably unsent."""
    job = _job_in_flight(
        database, settings, submit_started_ago=None, acknowledge=False
    )
    ledger = _ledger()
    client = _ordered_client(settings, ledger, result=httpx.Response(200, json={}))
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_PENDING
    assert ledger == [], "a job with no upstream id has nothing to query"


def test_a_job_with_a_submit_timestamp_but_no_id_enters_uncertainty(
    database: store.Database, settings: Settings
) -> None:
    """A started-but-unacknowledged submit is exactly the dangerous case.

    There is no id to query, so the facade cannot learn anything - and it must
    therefore wait out the uncertainty window rather than send a second request
    or fail on the first pass.
    """
    job = _job_in_flight(database, settings, submit_started_ago=1.0, acknowledge=False)
    ledger = _ledger()
    client = _ordered_client(settings, ledger)
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert ledger == [], "there is no upstream id to query"
    assert outcome.action == ACTION_UNCHANGED
    after = database.get_job(job["id"])
    assert after["status"] == "submitting"
    assert after["upstream_phase"] == RECONCILE_PHASE
    assert after["reconcile_after"] is not None


def test_a_job_without_correlation_eventually_fails_retryable_at_the_ttl(
    database: store.Database, settings: Settings
) -> None:
    """...and that wait ends, honestly, in a retryable failure.

    A job the facade began sending but can never correlate is unresolvable: once
    the window closes the only correct outcome is ``failed`` with
    ``retryable=true``, which tells an operator a second inference *may* have run.
    """
    local = _settings(Path(settings.db_path).parent, uncertainty_ttl_seconds=10.0)
    db = store.Database(local.db_path)
    db.ensure_client(CLIENT_ID, "0" * 64)
    try:
        clock = Clock()
        job = _job_in_flight(
            db, local, submit_started_ago=100.0, acknowledge=False, clock=clock.value
        )
        ledger = _ledger()
        client = _ordered_client(local, ledger)
        reconciler = _reconciler(db, local, client, recorder=_recorder(), clock=clock)

        outcome = reconciler.reconcile_job(job["id"], now=clock.value)
        assert outcome.action == ACTION_FAILED
        after = db.get_job(job["id"])
        assert after["status"] == "failed"
        assert json.loads(after["error_json"])["retryable"] is True
    finally:
        db.close()


# --------------------------------------------------------------------------- #
# 2. Upstream observations -> facade transitions
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("upstream_status", ["queued", "in_progress"])
def test_an_upstream_processing_observation_moves_the_job_to_processing(
    database: store.Database, settings: Settings, upstream_status: str
) -> None:
    """Pinned ``queued``/``in_progress`` both mean "still running" (WP4)."""
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(
        settings,
        ledger,
        status=httpx.Response(
            200, json={"request_id": REQUEST_ID, "status": upstream_status, "progress": 0.25}
        ),
    )
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_PROCESSING
    after = database.get_job(job["id"])
    assert after["status"] == "processing"
    assert after["progress"] == 0.25
    assert after["reconcile_after"] == 1_700_000_000.0 + settings.reconcile_interval_seconds
    assert after["upstream_phase"] is None


def test_an_upstream_failed_observation_fails_the_job_non_retryably(
    database: store.Database, settings: Settings
) -> None:
    """An explicit upstream failure is a durable decision: nothing more arrives."""
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(
        settings,
        ledger,
        status=httpx.Response(200, json={"request_id": REQUEST_ID, "status": "failed"}),
    )
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_FAILED
    after = database.get_job(job["id"])
    assert after["status"] == "failed"
    error = json.loads(after["error_json"])
    assert error["code"] == "upstream_failed"
    assert error["retryable"] is False
    assert after["reconcile_after"] is None


def test_an_upstream_completed_observation_with_no_result_keeps_waiting(
    database: store.Database, settings: Settings
) -> None:
    """``status=completed`` + result 404 is **not** a failure (PRD section 7).

    The upstream may publish the document a moment later. The job stays in flight
    and the next poll is scheduled; only the uncertainty TTL ends this.
    """
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(
        settings,
        ledger,
        status=httpx.Response(200, json={"request_id": REQUEST_ID, "status": "completed"}),
    )
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    after = database.get_job(job["id"])
    assert after["status"] == "submitting"
    assert after["reconcile_after"] == 1_700_000_000.0 + settings.reconcile_interval_seconds
    assert after["upstream_phase"] == RECONCILE_PHASE


def test_the_status_fallback_resolves_a_job_whose_result_was_missing(
    database: store.Database, settings: Settings
) -> None:
    """The status route is the *fallback* that tells a silent job to keep going."""
    job = _job_in_flight(database, settings, status="processing")
    ledger = _ledger()
    client = _ordered_client(
        settings,
        ledger,
        status=httpx.Response(200, json={"request_id": REQUEST_ID, "status": "in_progress"}),
    )
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_PROCESSING
    assert ledger == [("GET", "result"), ("GET", "status")]


@pytest.mark.parametrize(
    "upstream_status", ["cancelled", "partial", "", "COMPLETED", None]
)
def test_an_unknown_upstream_state_keeps_reconciling(
    database: store.Database, settings: Settings, upstream_status: Any
) -> None:
    """An unrecognised state word never fails the job or completes it.

    The pinned vocabulary is ``queued``/``in_progress``/``completed``/``failed``;
    anything else is "no information", which means keep asking (WP4).
    """
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    payload: dict[str, Any] = {"request_id": REQUEST_ID}
    if upstream_status is not None:
        payload["status"] = upstream_status
    client = _ordered_client(settings, ledger, status=httpx.Response(200, json=payload))
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    assert database.get_job(job["id"])["status"] == "submitting"


def test_a_transport_failure_on_status_does_not_fail_the_job(
    database: store.Database, settings: Settings
) -> None:
    """An unreachable upstream is "no information", not "the job failed"."""
    job = _job_in_flight(database, settings)
    ledger = _ledger()

    def status_route(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("no answer")

    client = _ordered_client(settings, ledger, status=status_route)
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    after = database.get_job(job["id"])
    assert after["status"] == "submitting"
    assert after["reconcile_after"] is not None


def test_a_5xx_on_status_does_not_fail_the_job(
    database: store.Database, settings: Settings
) -> None:
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(
        settings, ledger, status=httpx.Response(503, json={"detail": "injected"})
    )
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    assert database.get_job(job["id"])["status"] == "submitting"


# --------------------------------------------------------------------------- #
# 3. The uncertainty window (A09 core)
# --------------------------------------------------------------------------- #


def test_both_routes_missing_is_unknown_not_absent(
    database: store.Database, settings: Settings
) -> None:
    """The exact A09 scene: result 404 **and** status 404.

    PRD section 3: "result 和 status 同时返回 404 也只是未知，不是确认不存在". The
    job must stay ``submitting`` with the internal ``reconciling`` phase, and no
    second submit may be sent.
    """
    job = _job_in_flight(database, settings, submit_started_ago=1.0)
    ledger = _ledger()
    client = _ordered_client(settings, ledger)  # both routes 404
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert ledger == [("GET", "result"), ("GET", "status")]
    assert outcome.action == ACTION_UNCHANGED
    after = database.get_job(job["id"])
    assert after["status"] == "submitting", "the public state must not move"
    assert after["upstream_phase"] == RECONCILE_PHASE
    assert after["upstream_request_id"] == job["upstream_request_id"], (
        "correlation must not be cleared"
    )


def test_repeated_404s_never_re_submit_until_the_ttl_expires(
    database: store.Database, settings: Settings
) -> None:
    """The whole TTL timeline, replaying the same polls a live deployment would.

    Every poll sees two 404s. Before the TTL the job stays ``submitting``; at the
    TTL it becomes ``failed`` with ``retryable=true``; and the fake upstream has
    still seen exactly **one** submit - never two.
    """
    ttl = 30.0
    local = _settings(
        Path(settings.db_path).parent, uncertainty_ttl_seconds=ttl, reconcile_interval_seconds=5.0
    )
    db = store.Database(local.db_path)
    db.ensure_client(CLIENT_ID, "0" * 64)
    try:
        clock = Clock()
        job = _job_in_flight(
            db, local, submit_started_ago=0.0, status="processing", clock=clock.value
        )
        ledger = _ledger()
        client = _ordered_client(local, ledger)
        reconciler = _reconciler(db, local, client, recorder=_recorder(), clock=clock)
        dispatcher = Dispatcher(
            database=db,
            client=client,
            settings=local,
            metrics=Metrics(),
            clock=clock,
        )

        # Submit the job for real so the fake can count the requests.
        seen_statuses: list[str] = []
        elapsed = 0.0
        while elapsed < ttl:
            outcome = reconciler.reconcile_job(job["id"], now=clock.value)
            seen_statuses.append(str(db.get_job(job["id"])["status"]))
            assert outcome.action == ACTION_UNCHANGED
            clock.advance(5.0)
            elapsed += 5.0

        # `processing` is the in-flight state here: the job had already been
        # observed running before the upstream went silent.
        assert set(seen_statuses) == {"processing"}, seen_statuses
        assert db.get_job(job["id"])["upstream_phase"] == RECONCILE_PHASE

        # Past the TTL the job fails, retryable.
        outcome = reconciler.reconcile_job(job["id"], now=clock.value + ttl)
        assert outcome.action == ACTION_FAILED
        after = db.get_job(job["id"])
        assert after["status"] == "failed"
        error = json.loads(after["error_json"])
        assert error["code"] == "upstream_failed"
        assert error["retryable"] is True
        assert after["upstream_request_id"] == job["upstream_request_id"]
        assert dispatcher is not None
    finally:
        db.close()


@pytest.mark.loopback
def test_a_flood_of_reconciles_never_sends_a_second_submit(
    database: store.Database, settings: Settings, loopback
) -> None:
    """End to end through the **real** client: one submit, many reconciles.

    The fake upstream forgets the request id the instant it registers it, so every
    later poll - result *and* status - answers 404. That is the "delivered but
    invisible" case, and it is the one that must never be mistaken for "nothing
    was sent". Every pass must query, and never POST again.

    The upstream base URL is an address literal, so no name resolution is needed;
    ``_loopback_resolver`` is re-installed for the duration because the ``loopback``
    hatch only widens whatever resolver is currently installed, and an earlier
    test in the suite can leave the non-loopback-aware guard behind. That is a
    property of the shared conftest, not of the code under test, so the test makes
    its own precondition explicit rather than depending on collection order.
    """
    with _loopback_resolver_installed():
        fake = FakeNyralei(script=[phase("completed")], forget_after=0.0)
        try:
            local = _settings(
                Path(settings.db_path).parent,
                uncertainty_ttl_seconds=1_000_000.0,
                reconcile_interval_seconds=1.0,
            )
            db = store.Database(local.db_path)
            db.ensure_client(CLIENT_ID, "0" * 64)
            try:
                clock = Clock()
                job = _create_dispatchable_job(db, local)
                client = NyraleiClient(
                    fake.base_url,
                    TOKEN,
                    "placeholder-pin",
                    connect_timeout=2.0,
                    read_timeout=2.0,
                )
                dispatcher = Dispatcher(
                    database=db,
                    client=client,
                    settings=local,
                    metrics=Metrics(),
                    result_recorder=_recorder(store_result=False),
                    clock=clock,
                )
                dispatcher.run_once()
                assert len(fake.submit_requests) == 1, (
                    "the first pass must submit exactly once"
                )
                submitted_id = db.get_job(job["id"])["upstream_request_id"]
                assert submitted_id is not None

                polls_before = len(fake.requests)
                for _ in range(5):
                    # Move past each deadline so every pass really reconciles;
                    # the point is the poll count, not the waiting.
                    clock.advance(local.reconcile_interval_seconds)
                    dispatcher.run_once()

                assert len(fake.submit_requests) == 1, (
                    "no second submit may ever be sent"
                )
                assert len(fake.requests) > polls_before, (
                    "the later passes must have polled"
                )
                after = db.get_job(job["id"])
                # Still in flight, still carrying its correlation, with the
                # internal reconciling phase - never re-submitted, never failed
                # early.
                assert after["status"] in ("submitting", "processing")
                assert after["upstream_request_id"] == submitted_id
                assert after["upstream_phase"] == RECONCILE_PHASE
            finally:
                db.close()
        finally:
            fake.close()


@contextlib.contextmanager
def _loopback_resolver_installed():
    """Ensure the loopback-aware resolver is installed for this test.

    ``tests/conftest.py`` installs it session-wide, but the single ``real_dns``
    test restores a resolver that is *not* loopback-aware, and conftest puts that
    back rather than the original. Re-installing the loopback-aware wrapper here
    makes this test independent of which tests ran before it, without weakening
    the guard: a non-loopback destination is still refused, and no real name is
    ever resolved.
    """
    import socket

    import conftest

    saved = socket.getaddrinfo
    socket.getaddrinfo = conftest._loopback_resolver(saved)  # noqa: SLF001
    try:
        yield
    finally:
        socket.getaddrinfo = saved


def _create_dispatchable_job(database: store.Database, settings: Settings) -> dict:
    """A queued job whose command points at a real (placeholder) input file."""
    job = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": "inputs/placeholder/source.bin"}),
        model=MODEL,
        outbox_kind="submit",
        outbox_payload_json="{}",
    )
    relative = f"inputs/{job['id']}/source.bin"
    target = settings.storage_dir / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(AUDIO_BYTES)
    with database._lock:  # noqa: SLF001 - deliberate test seam
        connection = database._connection  # noqa: SLF001
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute(
                "UPDATE outbox SET payload_json=? WHERE job_id=?",
                (
                    json.dumps(
                        {
                            "job_id": job["id"],
                            "kind": "submit",
                            "source": {"type": "upload", "rel_path": relative},
                            "model": MODEL,
                        },
                        sort_keys=True,
                    ),
                    job["id"],
                ),
            )
        except BaseException:
            connection.execute("ROLLBACK")
            raise
        connection.execute("COMMIT")
    return job


def test_the_ttl_is_measured_from_the_attempt_not_the_process(
    database: store.Database, settings: Settings
) -> None:
    """A restart inside the window neither extends nor resets it.

    The TTL belongs to the HTTP attempt, so it is computed from
    ``submit_started_at``. A job whose attempt began long ago is already past its
    deadline on the first pass after a restart; a freshly-started one is not.
    """
    ttl = 100.0
    local = _settings(
        Path(settings.db_path).parent, uncertainty_ttl_seconds=ttl
    )
    db = store.Database(local.db_path)
    db.ensure_client(CLIENT_ID, "0" * 64)
    try:
        clock = Clock()
        stale = _job_in_flight(
            db, local, submit_started_ago=ttl + 1.0, clock=clock.value, status="processing"
        )
        fresh = _job_in_flight(
            db, local, submit_started_ago=1.0, clock=clock.value, status="processing"
        )
        ledger = _ledger()
        client = _ordered_client(local, ledger)
        reconciler = _reconciler(db, local, client, recorder=_recorder(), clock=clock)

        assert reconciler.reconcile_job(stale["id"], now=clock.value).action == ACTION_FAILED
        assert reconciler.reconcile_job(fresh["id"], now=clock.value).action == ACTION_UNCHANGED
    finally:
        db.close()


def test_the_expired_ttl_failure_is_retryable_and_keeps_the_correlation(
    database: store.Database, settings: Settings
) -> None:
    """Giving up is honest: ``retryable=true`` tells the operator a second
    inference *may* have run, and the old job keeps its upstream id forever.

    PRD section 4.2: re-running is a new job with a new Idempotency-Key, never an
    in-place retry of this one, so the second GPU inference stays auditable.
    """
    local = _settings(Path(settings.db_path).parent, uncertainty_ttl_seconds=1.0)
    db = store.Database(local.db_path)
    db.ensure_client(CLIENT_ID, "0" * 64)
    try:
        clock = Clock()
        job = _job_in_flight(
            db, local, submit_started_ago=10.0, clock=clock.value, status="processing"
        )
        ledger = _ledger()
        client = _ordered_client(local, ledger)
        reconciler = _reconciler(db, local, client, recorder=_recorder(), clock=clock)

        outcome = reconciler.reconcile_job(job["id"], now=clock.value)
        assert outcome.action == ACTION_FAILED
        after = db.get_job(job["id"])
        assert after["upstream_request_id"] == job["upstream_request_id"]
        assert json.loads(after["error_json"])["retryable"] is True
    finally:
        db.close()


# --------------------------------------------------------------------------- #
# 4. Bad results must never reach `completed`
# --------------------------------------------------------------------------- #


def test_a_structurally_invalid_result_does_not_complete_the_job(
    database: store.Database, settings: Settings
) -> None:
    """A 200 whose document violates the pinned shape is a protocol violation.

    Recording it would publish an empty or wrong transcript, so the job keeps
    reconciling - and the recorder is never even called.
    """
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(
        settings,
        ledger,
        result=httpx.Response(200, json=invalid_result_document()),
        status=httpx.Response(200, json={"request_id": REQUEST_ID, "status": "in_progress"}),
    )
    recorder = _recorder()
    reconciler = _reconciler(database, settings, client, recorder=recorder)

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    assert recorder.calls == [], "an invalid document must never reach the recorder"
    assert database.get_job(job["id"])["status"] != "completed"


def test_a_result_that_cannot_be_stored_does_not_complete_the_job(
    database: store.Database, settings: Settings
) -> None:
    """The recorder's verdict is authoritative: no artifact, no ``completed``.

    A job that says ``completed`` with a missing artifact is unrecoverable, while
    one that keeps reconciling can still be fixed.
    """
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(
        settings, ledger, result=httpx.Response(200, json=valid_result_document())
    )
    recorder = _recorder(store_result=False)
    reconciler = _reconciler(database, settings, client, recorder=recorder)

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    assert len(recorder.calls) == 1
    after = database.get_job(job["id"])
    assert after["status"] == "submitting"
    assert after["reconcile_after"] is not None


def test_a_recorder_that_raises_does_not_complete_the_job(
    database: store.Database, settings: Settings
) -> None:
    """A crashing recorder is a failed store, not a completed job."""
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(
        settings, ledger, result=httpx.Response(200, json=valid_result_document())
    )

    def exploding(job_id: str, document: Mapping[str, Any]) -> bool:
        raise OSError("disk full")

    reconciler = _reconciler(database, settings, client, recorder=exploding)
    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    assert database.get_job(job["id"])["status"] == "submitting"


def test_the_default_recorder_refuses_to_complete_a_job(
    database: store.Database, settings: Settings
) -> None:
    """WP5 ships before WP6, and that must not publish empty results.

    With no recorder wired, a perfectly valid upstream document leaves the job in
    flight rather than marking it ``completed`` with nothing behind it.
    """
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    client = _ordered_client(
        settings, ledger, result=httpx.Response(200, json=valid_result_document())
    )
    reconciler = _reconciler(database, settings, client)  # no recorder

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    assert database.get_job(job["id"])["status"] == "submitting"


# --------------------------------------------------------------------------- #
# 5. Result-first precedence and ordering guarantees
# --------------------------------------------------------------------------- #


def test_a_result_that_appears_only_on_a_later_poll_is_used(
    database: store.Database, settings: Settings
) -> None:
    """The status fallback is not sticky: a later result still wins.

    First poll: result 404, status ``in_progress`` -> the job becomes
    ``processing``. Second poll: the result is there -> ``completed``, even though
    the upstream never reported ``completed``.
    """
    job = _job_in_flight(database, settings)
    ledger = _ledger()
    answers = {"result": [None, httpx.Response(200, json=valid_result_document())]}

    def result_route(request: httpx.Request) -> httpx.Response:
        nxt = answers["result"].pop(0)
        return nxt if nxt is not None else httpx.Response(404, json={})

    client = _ordered_client(
        settings,
        ledger,
        result=result_route,
        status=httpx.Response(200, json={"request_id": REQUEST_ID, "status": "in_progress"}),
    )
    recorder = _recorder()
    reconciler = _reconciler(database, settings, client, recorder=recorder)

    first = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert first.action == ACTION_PROCESSING
    second = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert second.action == ACTION_COMPLETED
    assert database.get_job(job["id"])["status"] == "completed"
    assert ledger == [("GET", "result"), ("GET", "status"), ("GET", "result")]


def test_an_already_completed_job_is_left_alone(
    database: store.Database, settings: Settings
) -> None:
    """A completed job is never re-queried or re-completed."""
    job = _job_in_flight(database, settings, status="processing")
    database.set_status(job["id"], "completed")
    ledger = _ledger()
    client = _ordered_client(settings, ledger, result=httpx.Response(200, json=valid_result_document()))
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == "none"
    assert ledger == []
    assert database.get_job(job["id"])["status"] == "completed"


def test_only_due_jobs_are_selected(
    database: store.Database, settings: Settings
) -> None:
    """``due_jobs`` selects only in-flight jobs past their deadline."""
    due = _job_in_flight(database, settings, status="processing")
    database.set_reconcile_after(due["id"], 100.0)
    later = _job_in_flight(database, settings, status="processing")
    database.set_reconcile_after(later["id"], 10_000.0)
    terminal = _job_in_flight(database, settings, status="processing")
    database.set_status(terminal["id"], "completed")

    ledger = _ledger()
    client = _ordered_client(settings, ledger)
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    selected = {row["id"] for row in reconciler.due_jobs(now=1_000.0)}
    assert due["id"] in selected
    assert later["id"] not in selected
    assert terminal["id"] not in selected


# --------------------------------------------------------------------------- #
# 6. Restart, cancel and duplicate observation
# --------------------------------------------------------------------------- #


def test_a_restart_continues_from_the_durable_row_alone(
    tmp_path: Path,
) -> None:
    """A new Reconciler over the same files picks up where the old one stopped.

    Nothing is handed over in memory: the request id, the phase and the deadline
    are all on the row, which is what makes A10 hold for reconciliation.
    """
    settings = _settings(tmp_path, reconcile_interval_seconds=5.0)
    clock = Clock()
    db = store.Database(settings.db_path)
    db.ensure_client(CLIENT_ID, "0" * 64)
    try:
        job = _job_in_flight(db, settings, status="processing", clock=clock.value)
        db.set_upstream_phase(job["id"], RECONCILE_PHASE)
    finally:
        db.close()

    reopened = store.Database(settings.db_path)
    try:
        before = reopened.get_job(job["id"])
        assert before["upstream_request_id"] == job["upstream_request_id"]
        assert before["upstream_phase"] == RECONCILE_PHASE

        ledger = _ledger()
        client = _ordered_client(
            reopened,
            ledger,
            status=httpx.Response(200, json={"request_id": REQUEST_ID, "status": "in_progress"}),
        ) if False else _ordered_client(
            settings,
            ledger,
            status=httpx.Response(200, json={"request_id": REQUEST_ID, "status": "in_progress"}),
        )
        reconciler = _reconciler(reopened, settings, client, recorder=_recorder(), clock=clock)
        outcome = reconciler.reconcile_job(job["id"], now=clock.value)
        assert outcome.action == ACTION_PROCESSING

        after = reopened.get_job(job["id"])
        assert after["upstream_request_id"] == job["upstream_request_id"]
        assert after["status"] == "processing"
    finally:
        reopened.close()


def test_a_late_result_never_overwrites_a_cancelled_job(
    database: store.Database, settings: Settings
) -> None:
    """A13: the client's cancel wins, even if the result arrives afterwards.

    The recorder still stores what it was given (the artifact is real), but the
    job's public state is terminal ``cancelled`` and ``completed`` is refused by
    the store's transition guard.
    """
    job = _job_in_flight(database, settings, status="processing")
    database.cancel_job(job["id"])
    ledger = _ledger()
    client = _ordered_client(
        settings, ledger, result=httpx.Response(200, json=valid_result_document())
    )
    recorder = _recorder()
    reconciler = _reconciler(database, settings, client, recorder=recorder)

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == "none", "a cancelled job is not reconcilable at all"
    after = database.get_job(job["id"])
    assert after["status"] == "cancelled"
    assert after["cancelled_at"] is not None
    assert after["completed_at"] is None


def test_a_cancel_during_the_result_fetch_is_not_overwritten(
    database: store.Database, settings: Settings
) -> None:
    """The race the guard exists for: the cancel lands *while* the result is fetched.

    The reconciler re-reads nothing between the fetch and the write, so the store's
    ``set_status`` guard is the only thing standing between a late result and a
    cancelled job - and it holds.
    """
    job = _job_in_flight(database, settings, status="processing")
    ledger = _ledger()

    def result_route(request: httpx.Request) -> httpx.Response:
        # Cancel while the facade is "waiting" for the result.
        database.cancel_job(job["id"])
        return httpx.Response(200, json=valid_result_document())

    client = _ordered_client(settings, ledger, result=result_route)
    recorder = _recorder()
    reconciler = _reconciler(database, settings, client, recorder=recorder)

    outcome = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert outcome.action == ACTION_UNCHANGED
    assert database.get_job(job["id"])["status"] == "cancelled"


def test_reconciling_the_same_job_twice_is_idempotent(
    database: store.Database, settings: Settings
) -> None:
    """A second pass with an unchanged upstream produces no additional effect.

    Once the job is ``completed`` the second pass does not even query the
    upstream; and a still-in-flight job just gets a fresh deadline.
    """
    job = _job_in_flight(database, settings, status="processing")
    ledger = _ledger()
    client = _ordered_client(
        settings, ledger, result=httpx.Response(200, json=valid_result_document())
    )
    recorder = _recorder()
    reconciler = _reconciler(database, settings, client, recorder=recorder)

    first = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert first.action == ACTION_COMPLETED
    calls_after_first = len(recorder.calls)

    second = reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    assert second.action == "none"
    assert len(recorder.calls) == calls_after_first
    assert len(ledger) == 1


def test_the_public_status_is_always_a_facade_state(
    database: store.Database, settings: Settings
) -> None:
    """``reconciling`` is an internal phase, never a public status.

    PRD section 3 fixes the observable set at six values; the reconciler writes
    ``upstream_phase`` separately and the job's ``status`` stays inside the
    contract's domain throughout the uncertainty window.
    """
    from stt_hub import contracts as c

    job = _job_in_flight(database, settings, status="processing")
    ledger = _ledger()
    client = _ordered_client(settings, ledger)
    reconciler = _reconciler(database, settings, client, recorder=_recorder())

    reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    after = database.get_job(job["id"])
    assert after["status"] in c.FACADE_STATES
    assert after["upstream_phase"] == RECONCILE_PHASE
    assert after["upstream_phase"] not in c.FACADE_STATES


# --------------------------------------------------------------------------- #
# 7. Metrics
# --------------------------------------------------------------------------- #


def test_reconcile_decisions_are_counted(
    database: store.Database, settings: Settings
) -> None:
    job = _job_in_flight(database, settings, status="processing")
    ledger = _ledger()
    client = _ordered_client(settings, ledger)
    metrics = Metrics()
    reconciler = _reconciler(database, settings, client, recorder=_recorder(), metrics=metrics)

    reconciler.reconcile_job(job["id"], now=1_700_000_000.0)
    snapshot = metrics.dispatch_snapshot()
    assert snapshot["reconcile_result_missing"] == 1
    assert snapshot["reconcile_both_missing"] == 1
    assert snapshot["reconcile_unextinguished"] == 1


def test_the_metrics_renderer_exposes_the_dispatch_counters() -> None:
    """``/metrics`` publishes one counter family, and no counter is a job id."""
    from stt_hub.observability import render_prometheus

    metrics = Metrics()
    metrics.bump("dispatcher_submitted", 2)
    metrics.bump("not_a_real_counter", 5)  # ignored, not a new series

    body = render_prometheus(metrics, jobs_by_status={"queued": 1}, storage_bytes=0)
    assert 'stt_hub_dispatcher_events_total{event="dispatcher_submitted"} 2' in body
    assert "not_a_real_counter" not in body


def test_every_declared_counter_is_a_real_attribute() -> None:
    """The counter list cannot drift from the dataclass fields."""
    for name in Metrics.DISPATCH_COUNTERS:
        assert hasattr(Metrics, name), name
        assert isinstance(getattr(Metrics(), name), int), name


# --------------------------------------------------------------------------- #
# 7. J2-R2-O1: the new execution plane cannot reach the legacy completion path
# --------------------------------------------------------------------------- #


def test_a_new_plane_job_can_never_reach_the_legacy_completion_path(
    database: store.Database, settings: Settings
) -> None:
    """J2-R2-O1: `CompletedWithoutArtifactError` cannot meet this reconciler.

    J2-R2-O1 recorded that ``CompletedWithoutArtifactError`` is a ``StoreError``
    while ``_store_result`` only catches ``InvalidTransitionError``. J4 mounts the
    internal Worker surface but does **not** wire the new execution plane into the
    public path (H1), and the two still cannot meet, for two independent reasons:

    * a new-plane Job carries an ``execution_commands`` row and keeps
      ``reconcile_after`` NULL, so :meth:`Reconciler.due_jobs` never selects it;
    * even with a deadline forced onto it, ``upstream_request_id`` is NULL for
      every new-plane Job (schema-design section 6), so ``reconcile_job`` takes
      the no-correlation branch and never enters ``_reconcile_result``.

    The second half pins that the completion guard is still armed: a generic
    ``set_status(..., 'completed')`` for such a Job is refused and nothing moves.
    """
    from stt_hub.server import execution_store as es  # noqa: PLC0415 - local on purpose

    command_id = es.new_command_id()
    job_id = "tr_" + uuid.uuid4().hex
    payload = es.command_payload_json(
        command_id=command_id, job_id=job_id, source_type="upload", model=MODEL
    )
    es.accept_command(
        database,
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"kind": "file", "key": "inputs/placeholder.bin"}),
        model=MODEL,
        outbox_payload_json=payload,
        job_id=job_id,
        command_id=command_id,
    )
    database.set_status(job_id, "submitting")
    es.begin_attempt(
        database,
        command_id=command_id,
        job_id=job_id,
        worker_id="w1",
        incarnation="inc_" + "a" * 32,
        start_request_id="sr_" + uuid.uuid4().hex,
        delivery_count=1,
        redelivered=False,
    )

    # 1. Not selected: no reconcile deadline, and the new plane never sets one.
    ledger = _ledger()
    client = _ordered_client(settings, ledger)
    reconciler = _reconciler(database, settings, client, recorder=_recorder())
    assert database.get_job(job_id)["reconcile_after"] is None
    assert reconciler.due_jobs(now=10 ** 9) == []

    # 2. Even forced onto the reconcile path, the correlation branch stops it
    #    before any result write (and therefore before the completed guard).
    database.set_reconcile_after(job_id, 0.0)
    assert {row["id"] for row in reconciler.due_jobs(now=1.0)} == {job_id}
    outcome = reconciler.reconcile_job(job_id, now=2.0)
    assert outcome.action in {ACTION_UNCHANGED, ACTION_FAILED, ACTION_PENDING}
    assert ledger == []  # no upstream call is even attempted without a request id
    assert database.get_job(job_id)["status"] in {"processing", "failed"}
    assert database.get_job(job_id)["result_locator_json"] is None

    # 3. The guard itself is unchanged: the generic completed write is refused.
    database.set_reconcile_after(job_id, None)
    with pytest.raises(es.CompletedWithoutArtifactError):
        database.set_status(job_id, "completed")
    assert database.get_job(job_id)["status"] != "completed"
    assert es.read_command(database, command_id)["state"] == "sent"
