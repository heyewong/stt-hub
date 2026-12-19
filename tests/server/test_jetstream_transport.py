"""J3 unit layer: pure publisher/consumer/monitor logic over a fake transport.

Scope (``docs/program/execution-plan.md`` J3): the *logic* of the JetStream
transport - retry with the same ``command_id``, the dedup-window boundary, the
capacity/backpressure decision, the error-classification mapping, the
protocol-v1 section 6 ACK/NAK action table (including the stale-ACK rule), the
bounded exhaustion monitor, the H1 single-consumer guard, and log/metric
redaction.

**These tests are not the broker gate.** An in-memory transport can only prove
what this process decides; dedup windows, restart durability, ack-wait
redelivery, real capacity refusal and the MaxDeliver advisory are properties of
a real ``nats-server`` and are only claimed in
``tests/server/test_jetstream_broker.py`` (B06). Nothing here is evidence for
those, and the fake deliberately models the broker no more precisely than the
publisher's decisions require.

Everything is local: a temporary SQLite file, synthetic ids and literal digests,
no socket, no broker, no credential.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from nats.errors import ConnectionClosedError, NoRespondersError, NoServersError
from nats.js.errors import APIError, NoStreamResponseError, NotFoundError, ServiceUnavailableError

from stt_hub import config as config_module
from stt_hub.server import db as dbmod
from stt_hub.server import execution_store as es
from stt_hub.server import jetstream as js
from stt_hub.server.db import Database

MIGRATIONS_DIR = Path(dbmod.__file__).resolve().parent / "migrations"
#: ``.../src/stt_hub`` - the package root the H1 scans walk.
SRC_ROOT = MIGRATIONS_DIR.parents[1]

CLIENT_ID = "client-alpha"
CLIENT_TOKEN_HASH = "0" * 64


# --------------------------------------------------------------------------- #
# Fake transport
# --------------------------------------------------------------------------- #


class _FakeHandle:
    """``DeliveryHandle`` for the fake broker."""

    def __init__(self, record: dict[str, Any]) -> None:
        self._record = record

    async def ack(self) -> None:
        self._record["acks"] += 1

    async def nak(self, delay: float | None = None) -> None:
        self._record["naks"].append(delay)

    async def in_progress(self) -> None:
        self._record["renewals"] += 1


class FakeTaskTransport:
    """In-memory stand-in for :class:`js.NatsTaskTransport`.

    It models exactly three broker behaviours the publisher's logic depends on:
    a ``Nats-Msg-Id`` dedup window, a capacity refusal, and a queued failure
    that is classified through the *real* :func:`js.classify_publish_error`.
    Anything else the real broker does is out of scope here by construction.
    """

    def __init__(
        self,
        config: js.JetStreamConfig,
        *,
        max_msgs: int | None = None,
        clock: Any = None,
    ) -> None:
        self.config = config
        self.connected = False
        self.closed = False
        self.publishes: list[tuple[str, bytes]] = []
        self.stored: list[tuple[str, bytes]] = []
        self.seen_ids: dict[str, float] = {}
        self.failures: list[BaseException] = []
        self.state = {"messages": 0, "bytes": 0, "consumer_count": 1}
        self.max_msgs = max_msgs if max_msgs is not None else config.max_msgs
        self.messages: dict[int, bytes] = {}
        self.deliveries: list[dict[str, Any]] = []
        self._clock = clock or time.monotonic

    # -- lifecycle ---------------------------------------------------------- #

    async def connect(self) -> None:
        self.connected = True

    async def close(self) -> None:
        self.closed = True

    async def ensure_stream(self) -> dict[str, Any]:
        return {"stream": self.config.stream}

    async def ensure_consumer(self) -> dict[str, Any]:
        return {"consumer": self.config.consumer}

    async def stream_state(self) -> dict[str, Any]:
        return dict(self.state)

    # -- publish ------------------------------------------------------------ #

    async def publish_command(self, *, command_id: str, payload: bytes) -> js.PublishOutcome:
        self.publishes.append((command_id, payload))
        if self.failures:
            return js.classify_publish_error(self.failures.pop(0))
        if len(self.stored) >= self.max_msgs:
            return js.classify_publish_error(
                APIError(err_code=10077, description="insufficient storage")
            )
        now = self._clock()
        previous = self.seen_ids.get(command_id)
        if previous is not None and now - previous <= self.config.duplicate_window_seconds:
            return js.PublishOutcome(js.DUPLICATE, "broker_dedup_window")
        self.seen_ids[command_id] = now
        self.stored.append((command_id, payload))
        self.messages[len(self.messages) + 1] = payload
        self.state = {
            "messages": len(self.stored),
            "bytes": sum(len(body) for _id, body in self.stored),
            "consumer_count": 1,
        }
        return js.PublishOutcome(js.PUBLISHED)

    async def get_message(self, sequence: int) -> bytes | None:
        return self.messages.get(sequence)

    async def get_message_command_id(self, sequence: int) -> str | None:
        body = self.messages.get(sequence)
        if body is None:
            return None
        try:
            return json.loads(body.decode("utf-8"))["command_id"]
        except Exception:  # pragma: no cover - defensive
            return None

    # -- deliveries --------------------------------------------------------- #

    def deliver(self, command_id: str, payload: bytes, *, delivery_count: int = 1) -> js.Delivery:
        record = {"acks": 0, "naks": [], "renewals": 0, "command_id": command_id}
        self.deliveries.append(record)
        return js.Delivery(
            command_id=command_id,
            payload=payload,
            stream=self.config.stream,
            consumer=self.config.consumer,
            delivery_count=delivery_count,
            redelivered=delivery_count > 1,
            handle=_FakeHandle(record),
        )


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def open_db(tmp_path: Path, name: str = "jetstream.sqlite3") -> Database:
    database = Database(tmp_path / name, migrations_dir=MIGRATIONS_DIR)
    database.ensure_client(CLIENT_ID, CLIENT_TOKEN_HASH)
    return database


def js_config(**overrides: Any) -> js.JetStreamConfig:
    base: dict[str, Any] = {
        "url": "nats://transport-user:transport-secret@broker.example.invalid:4222",
        "stream": "STT_TASKS",
        "consumer": "stt-worker",
        "subject": "stt.tasks.command",
        "max_msgs": 100,
        "max_bytes": 1_048_576,
        "max_age_seconds": 3600.0,
        "duplicate_window_seconds": 2.0,
        "max_deliver": 3,
        "retry_backoff_seconds": 1.0,
        "retry_backoff_max_seconds": 4.0,
    }
    base.update(overrides)
    return js.JetStreamConfig(**base)


def accept_command(database: Database, *, command_id: str | None = None, key: str | None = None):
    """Durably accept one execution command with a valid ``stt.command`` payload.

    Returns ``(accepted, payload_json)``. The ids are generated up front so the
    immutable message body and the stored rows carry the same values - exactly
    the shape the J5 create path builds in one transaction.
    """
    command = command_id or es.new_command_id()
    job = "tr_" + uuid.uuid4().hex
    payload = es.command_payload_json(
        command_id=command,
        job_id=job,
        source_type="upload",
        required_capabilities=["word_timestamps"],
    )
    accepted = es.accept_command(
        database,
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json='{"path":"inputs/placeholder-1"}',
        model="whisperx-large-v3",
        outbox_payload_json=payload,
        command_id=command,
        job_id=job,
        idempotency_key=key,
        metadata_json='{"source":"tests"}',
        filename="placeholder-source-1",
        size_bytes=1234,
        input_sha256="a" * 64,
        language="zh",
    )
    return accepted, payload


def publisher(
    database: Database,
    config: js.JetStreamConfig,
    transport: FakeTaskTransport | None = None,
    **kwargs: Any,
):
    transport = transport or FakeTaskTransport(config)
    metrics = js.TransportMetrics()
    pub = js.CommandPublisher(database, transport, config, metrics=metrics, **kwargs)
    return pub, transport, metrics


def run(coro):
    return asyncio.run(coro)


def outbox_rows(database: Database) -> list[dict[str, Any]]:
    return database.list_outbox()


# --------------------------------------------------------------------------- #
# 1. Publish retry: one command_id, forever
# --------------------------------------------------------------------------- #


def test_puback_timeout_defers_the_row_and_the_retry_reuses_one_command_id(tmp_path: Path):
    """C02: publish retry never changes the ``command_id``.

    The first attempt's puback is lost (timeout -> ``RETRY``), the second
    attempt succeeds. Both attempts carried the same id, the stream holds
    exactly one message, and the database still has exactly one Job, one command
    and one publish intent.
    """
    database = open_db(tmp_path)
    config = js_config()
    pub, transport, metrics = publisher(database, config)
    accepted, payload = accept_command(database)
    command_id = accepted["command_id"]

    transport.failures.append(asyncio.TimeoutError("puback lost"))
    first = run(pub.publish_due(now=1000.0))
    assert [record.status for record in first] == [js.RETRY]
    assert first[0].error_class == "puback_timeout"

    row = outbox_rows(database)[0]
    assert row["status"] == dbmod.OUTBOX_PENDING
    assert row["attempts"] == 1
    assert row["last_error"] == "puback_timeout"
    # Not sent yet: only a confirmed puback records `sent`.
    assert es.get_command(database.connection, command_id)["state"] == "pending"

    second = run(pub.publish_due(now=1000.0 + config.retry_backoff_seconds))
    assert [record.status for record in second] == [js.PUBLISHED]
    assert [published_id for published_id, _body in transport.publishes] == [
        command_id,
        command_id,
    ]
    assert len(transport.stored) == 1
    assert transport.stored[0][1] == payload.encode("utf-8")

    row = outbox_rows(database)[0]
    assert row["status"] == dbmod.OUTBOX_DONE
    # `outbox.attempts` counts *unconfirmed* publishes (schema-design section 0:
    # "puback 未确认时重发同一 command_id 的次数"), so one lost puback is one.
    assert row["attempts"] == 1
    assert es.get_command(database.connection, command_id)["state"] == "sent"
    assert len(database.list_outbox(accepted["job"]["id"])) == 1
    assert metrics.published == 1 and metrics.retried == 1


def test_puback_accounting_is_one_transaction_with_no_half_state(tmp_path: Path):
    """``outbox done`` and command ``sent`` are never half-applied."""
    database = open_db(tmp_path)
    config = js_config()
    pub, transport, _metrics = publisher(database, config)
    accepted, _payload = accept_command(database)
    run(pub.publish_due(now=1.0))
    row = outbox_rows(database)[0]
    command = es.get_command(database.connection, accepted["command_id"])
    assert (row["status"], command["state"]) == (dbmod.OUTBOX_DONE, "sent")
    assert command["sent_at"] is not None


def test_a_late_puback_never_lifts_a_terminal_command_back_to_sent(tmp_path: Path):
    """A duplicate puback after cancellation cannot resurrect the command."""
    database = open_db(tmp_path)
    config = js_config()
    accepted, _payload = accept_command(database)
    command_id = accepted["command_id"]
    database.cancel_job(accepted["job"]["id"])
    assert es.get_command(database.connection, command_id)["state"] == "cancelled"
    ack = es.record_publish_ack(database, command_id=command_id)
    assert ack.command_state == "cancelled"
    assert ack.wrote is False


# --------------------------------------------------------------------------- #
# 2. Dedup window boundary
# --------------------------------------------------------------------------- #


def test_inside_the_dedup_window_a_duplicate_is_absorbed_by_the_broker(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config(duplicate_window_seconds=60.0)
    pub, transport, metrics = publisher(database, config)
    accepted, _payload = accept_command(database)

    run(pub.publish_due(now=100.0))
    # A second publish intent for the same command can only exist as a retry of
    # the same row; force the row back to pending to model "the process died
    # before accounting".
    database.fail_outbox(outbox_rows(database)[0]["id"], "puback_timeout", 100.0)
    run(pub.publish_due(now=101.0))

    assert len(transport.publishes) == 2
    assert len(transport.stored) == 1, "the dedup window must absorb the duplicate"
    assert len(database.list_outbox(accepted["job"]["id"])) == 1
    assert metrics.duplicates == 1


def test_outside_the_window_a_duplicate_is_still_one_logical_command(tmp_path: Path):
    """The window is an optimisation: correctness comes from the durable rules."""
    clock = [0.0]
    database = open_db(tmp_path)
    config = js_config(duplicate_window_seconds=1.0)
    transport = FakeTaskTransport(config, clock=lambda: clock[0])
    pub, _t, _metrics = publisher(database, config, transport)
    accepted, _payload = accept_command(database)
    command_id = accepted["command_id"]

    run(pub.publish_due(now=1.0))
    database.fail_outbox(outbox_rows(database)[0]["id"], "puback_timeout", 1.0)
    clock[0] = 10.0  # far outside the declared window
    run(pub.publish_due(now=2.0))

    # The broker now stores the body twice - and that is *allowed*, because
    # both copies carry the same command_id, so the durable rules still resolve
    # to one command, one Job and one attempt lineage.
    assert len(transport.stored) == 2
    assert {cid for cid, _body in transport.stored} == {command_id}
    assert len(database.list_outbox(accepted["job"]["id"])) == 1
    assert database.count_outbox(kind="command") == 1

    # A redelivery of the older copy is the same begin/attempt decision as the
    # newer one: protocol-v1 section 4 rules 3-5 keep it at one active attempt.
    first = es.begin_attempt(
        database,
        command_id=command_id,
        job_id=accepted["job"]["id"],
        worker_id="w1",
        incarnation="inc_" + "a" * 32,
        start_request_id="sr_first",
        delivery_count=1,
        redelivered=False,
    )
    second = es.begin_attempt(
        database,
        command_id=command_id,
        job_id=accepted["job"]["id"],
        worker_id="w1",
        incarnation="inc_" + "a" * 32,
        start_request_id="sr_second",
        delivery_count=1,
        redelivered=False,
    )
    assert first.attempt_id == second.attempt_id, (
        "the same broker delivery replay must not create a second attempt"
    )
    assert len(es.list_attempts(database.connection, command_id)) == 1


# --------------------------------------------------------------------------- #
# 3. Capacity refusal / backpressure
# --------------------------------------------------------------------------- #


def test_a_capacity_refusal_is_observable_and_drops_nothing(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config()
    pub, transport, metrics = publisher(database, config)
    accepted, _payload = accept_command(database)
    transport.failures.append(APIError(err_code=10077, description="insufficient storage"))

    records = run(pub.publish_due(now=5.0))
    assert [record.status for record in records] == [js.CAPACITY]
    assert records[0].error_class == "capacity_rejected"
    row = outbox_rows(database)[0]
    assert row["status"] == dbmod.OUTBOX_PENDING
    assert row["last_error"] == "capacity_rejected"
    assert es.get_command(database.connection, accepted["command_id"])["state"] == "pending"
    assert metrics.capacity_rejected == 1
    # Nothing is lost: the command is still there, retryable.
    assert database.count_outbox(status=dbmod.OUTBOX_PENDING, kind="command") == 1


def test_stream_at_capacity_pauses_without_claiming_anything(tmp_path: Path):
    """No row is claimed while the broker is at a declared limit."""
    database = open_db(tmp_path)
    config = js_config(max_msgs=2)
    pub, transport, metrics = publisher(database, config)
    accept_command(database)
    transport.state = {"messages": 2, "bytes": 10, "consumer_count": 1}

    assert run(pub.publish_due(now=5.0)) == []
    assert transport.publishes == []
    assert metrics.paused == 1
    assert database.count_outbox(status=dbmod.OUTBOX_PENDING, kind="command") == 1
    assert all(row["status"] == dbmod.OUTBOX_PENDING for row in outbox_rows(database))
    assert run(pub.stream_pressure())["at_capacity"] is True


def test_a_full_outbox_backlog_is_reported_but_never_blocks_draining(tmp_path: Path):
    """Outbox backpressure is a create-path gate, not a publisher brake."""
    database = open_db(tmp_path)
    config = js_config(outbox_max_pending=1)
    pub, transport, _metrics = publisher(database, config)
    accept_command(database, key="k1")
    accept_command(database, key="k2")

    pressure = pub.outbox_pressure()
    assert pressure == {"pending": 2, "limit": 1, "under_limit": False}
    records = run(pub.publish_due(now=1.0))
    assert len(records) == 2 and all(record.status == js.PUBLISHED for record in records)
    assert len(transport.stored) == 2
    assert pub.outbox_pressure()["pending"] == 0


def test_the_claim_is_committed_before_the_broker_call(tmp_path: Path):
    """No store transaction is open across the network call."""
    database = open_db(tmp_path)
    config = js_config()
    pub, transport, _metrics = publisher(database, config)
    accept_command(database)
    seen: list[list[str]] = []

    original = transport.publish_command

    async def spy(*, command_id: str, payload: bytes):
        # `_write` takes an RLock, so a re-entrant call would succeed; the real
        # hazard is holding it across the network. Assert instead that the row
        # is already committed as `processing` when the broker call starts.
        seen.append([row["status"] for row in outbox_rows(database)])
        return await original(command_id=command_id, payload=payload)

    transport.publish_command = spy  # type: ignore[method-assign]
    run(pub.publish_due(now=1.0))
    assert seen == [[dbmod.OUTBOX_PROCESSING]], seen


# --------------------------------------------------------------------------- #
# 4. Error classification mapping
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("exc", "status", "error_class"),
    [
        (asyncio.TimeoutError("t"), js.RETRY, "puback_timeout"),
        (NoRespondersError(), js.RETRY, "no_responders"),
        (NoServersError(), js.RETRY, "broker_unavailable"),
        (ConnectionClosedError(), js.RETRY, "connection_lost"),
        (NoStreamResponseError(), js.RETRY, "stream_unavailable"),
        (NotFoundError(description="stream not found"), js.RETRY, "stream_missing"),
        (ServiceUnavailableError(), js.CAPACITY, "broker_pressure"),
        (APIError(err_code=10077, description="insufficient storage"), js.CAPACITY, "capacity_rejected"),
        (APIError(err_code=99999, description="maximum messages exceeded"), js.CAPACITY, "capacity_rejected"),
        (APIError(err_code=99999, description="maximum bytes exceeded"), js.CAPACITY, "capacity_rejected"),
        (APIError(err_code=1, description="something odd"), js.RETRY, "broker_error"),
        (RuntimeError("boom"), js.RETRY, "unexpected_error"),
        (ValueError("nope"), js.RETRY, "unexpected_error"),
    ],
)
def test_classification_is_total_and_unknown_errors_stay_retryable(exc, status, error_class):
    outcome = js.classify_publish_error(exc)
    assert outcome.status == status
    assert outcome.error_class == error_class
    assert outcome.retryable is (status != js.INVALID)


def test_classification_never_carries_the_exception_text():
    """A reason token is chosen from a closed vocabulary, never copied."""
    secret = "nats://user:hunter2@internal.example.invalid:4222/audio.wav"
    outcome = js.classify_publish_error(RuntimeError(secret))
    assert outcome.error_class == "unexpected_error"
    assert "hunter2" not in json.dumps(outcome.__dict__)


# --------------------------------------------------------------------------- #
# 5. Invalid publish intents and isolation from legacy rows
# --------------------------------------------------------------------------- #


def test_an_unusable_payload_is_retired_without_touching_canonical_state(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config()
    pub, transport, metrics = publisher(database, config)
    accepted = es.accept_command(
        database,
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json='{"path":"inputs/placeholder-1"}',
        model="whisperx-large-v3",
        outbox_payload_json='{"schema":"stt.command","command_id":"cmd_other"}',
        command_id=es.new_command_id(),
    )
    command_id = accepted["command_id"]
    records = run(pub.publish_due(now=1.0))
    assert [record.status for record in records] == [js.INVALID]
    assert transport.publishes == []
    row = outbox_rows(database)[0]
    assert row["status"] == dbmod.OUTBOX_FAILED
    assert row["last_error"] == "command_payload_invalid"
    # Publish accounting only: no Job/command terminal write is invented here.
    assert database.get_job(accepted["job"]["id"])["status"] == "queued"
    assert es.get_command(database.connection, command_id)["state"] == "pending"
    assert metrics.invalid == 1


def test_an_oversize_message_is_refused_before_the_broker_sees_it(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config(command_max_bytes=64)
    pub, transport, metrics = publisher(database, config)
    accept_command(database)
    records = run(pub.publish_due(now=1.0))
    assert [record.status for record in records] == [js.INVALID]
    assert transport.publishes == []
    assert metrics.invalid == 1


def test_the_publisher_never_claims_a_legacy_submit_row(tmp_path: Path):
    """H1: the two consumers are separated by ``kind`` inside the claim."""
    database = open_db(tmp_path)
    config = js_config()
    pub, transport, _metrics = publisher(database, config)
    legacy = database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json='{"path":"inputs/legacy"}',
        model="whisperx-large-v3",
        outbox_kind="submit",
        outbox_payload_json='{"schema":"stt.submit"}',
    )
    accept_command(database, key="command-key")

    run(pub.publish_due(now=1.0))
    rows = {row["kind"]: row for row in outbox_rows(database)}
    assert rows["submit"]["status"] == dbmod.OUTBOX_PENDING, (
        "the new publisher must not retire a legacy submit row"
    )
    assert rows["command"]["status"] == dbmod.OUTBOX_DONE
    assert len(transport.stored) == 1
    # And the legacy dispatcher's own plan for a command row is unchanged.
    from stt_hub.server import outbox as legacy_outbox

    assert database.get_job(legacy["id"])["status"] == "queued"
    consumer = legacy_outbox.OutboxConsumer(database)
    claimed = consumer.claim(now=time.time(), limit=10)
    kinds = {item.kind for item in claimed}
    assert kinds == {"submit"}, "the legacy consumer may only see its own kind"


def test_a_job_that_moved_on_is_never_dragged_back_into_publication(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config()
    pub, transport, metrics = publisher(database, config)
    accepted, _payload = accept_command(database)
    database.cancel_job(accepted["job"]["id"])
    # Cancelling settles the command and retires the outbox intent, so re-open
    # the row to model the race the guard exists for.
    database._write(
        lambda connection: connection.execute(
            "UPDATE outbox SET status=? WHERE command_id=?",
            (dbmod.OUTBOX_PENDING, accepted["command_id"]),
        )
    )
    records = run(pub.publish_due(now=1.0))
    assert [record.status for record in records] == [js.SKIPPED]
    assert transport.publishes == []
    assert metrics.skipped == 1


# --------------------------------------------------------------------------- #
# 6. protocol-v1 section 6 action table
# --------------------------------------------------------------------------- #


def test_the_action_table_matches_protocol_v1_section_6():
    expected = {
        "skip": js.ACK,
        "execute": js.EXECUTE,
        "accepted": js.ACK,
        "already_accepted": js.ACK,
        "conflict_result": js.ACK_PERMANENT_FAIL,
        "stale_attempt": js.HOLD,
        "terminal_job": js.ACK,
        "unauthorized": js.STOP_NO_ACK,
        "invalid_payload": js.PERMANENT_FAIL_NO_ACK,
        "version_unsupported": js.STOP_NO_ACK,
        "capability_unsupported": js.PERMANENT_FAIL_NO_ACK,
        "source_unavailable": js.SOURCE_REFRESH,
        "broker_pressure": js.NAK_DELAY,
        "internal_error": js.NAK_DELAY,
        "server_error": js.NAK_DELAY,
        "result_not_durable": js.RETRY_SUBMIT_NO_ACK,
        "delivery_exhausted": js.SETTLE_EXHAUSTED,
    }
    for response, action in expected.items():
        assert js.broker_action_for(response) == action, response


def test_terminal_priority_beats_every_branch():
    for response in ("conflict_result", "stale_attempt", "invalid_payload", "delivery_exhausted"):
        assert js.broker_action_for(response, job_terminal=True) == js.ACK
        assert js.broker_action_for(response, command_terminal=True) == js.ACK


def test_the_stale_rule_holds_the_delivery_instead_of_acking_or_naking_it():
    """C03: a stale attempt must not remove the current attempt's delivery."""
    action = js.broker_action_for("stale_attempt")
    assert action == js.HOLD
    assert action not in (js.ACK, js.NAK_DELAY)


def test_an_unknown_internal_code_is_refused_not_defaulted():
    with pytest.raises(js.TransportError):
        js.broker_action_for("not_a_real_code")


def test_consumer_actions_reach_the_delivery(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config(nak_delay_seconds=7.0)
    transport = FakeTaskTransport(config)
    consumer = js.TaskConsumer(transport, config)
    delivery = transport.deliver("cmd_" + "b" * 32, b"{}")

    run(consumer.perform(js.ACK, delivery))
    run(consumer.perform(js.NAK_DELAY, delivery))
    run(consumer.renew(delivery))
    run(consumer.perform(js.HOLD, delivery))
    record = transport.deliveries[0]
    assert record["acks"] == 1
    assert record["naks"] == [7.0]
    assert record["renewals"] == 1
    assert consumer.metrics.acked == 1 and consumer.metrics.naked == 1
    assert consumer.metrics.renewed == 1 and consumer.metrics.held == 1


def test_delivery_facts_are_the_begin_contract():
    delivery = js.Delivery(
        command_id="cmd_" + "c" * 32,
        payload=b"{}",
        stream="STT_TASKS",
        consumer="stt-worker",
        delivery_count=2,
        redelivered=True,
    )
    assert delivery.facts() == {
        "stream": "STT_TASKS",
        "consumer": "stt-worker",
        "delivery_count": 2,
        "redelivered": True,
    }
    assert delivery.payload_hash == hashlib.sha256(b"{}").hexdigest()


# --------------------------------------------------------------------------- #
# 7. Bounded exhaustion monitor
# --------------------------------------------------------------------------- #


def advisory(sequence: int, deliveries: int, *, stream: str = "STT_TASKS", consumer: str = "stt-worker") -> bytes:
    return json.dumps(
        {
            "type": "io.nats.jetstream.advisory.v1.max_deliver",
            "stream": stream,
            "consumer": consumer,
            "stream_seq": sequence,
            "deliveries": deliveries,
        }
    ).encode("utf-8")


def test_advisory_parsing_ignores_everything_that_is_not_ours():
    assert js.parse_max_deliver_advisory(
        advisory(4, 3), stream="STT_TASKS", consumer="stt-worker", max_deliver=3
    ) == (4, 3)
    # Below MaxDeliver: not exhausted.
    assert js.parse_max_deliver_advisory(
        advisory(4, 2), stream="STT_TASKS", consumer="stt-worker", max_deliver=3
    ) is None
    # Another stream/consumer: not ours.
    assert js.parse_max_deliver_advisory(
        advisory(4, 9, stream="OTHER"), stream="STT_TASKS", consumer="stt-worker", max_deliver=3
    ) is None
    assert js.parse_max_deliver_advisory(
        advisory(4, 9, consumer="other"), stream="STT_TASKS", consumer="stt-worker", max_deliver=3
    ) is None
    # Malformed bodies never raise.
    for payload in (b"not json", b"[]", b"", b'{"stream":"STT_TASKS"}', b'{"stream":"STT_TASKS","consumer":"stt-worker","stream_seq":"x","deliveries":9}'):
        assert js.parse_max_deliver_advisory(
            payload, stream="STT_TASKS", consumer="stt-worker", max_deliver=3
        ) is None


def test_the_monitor_candidate_set_is_bounded(tmp_path: Path):
    """A repeating advisory cannot grow the monitor without limit."""
    database = open_db(tmp_path)
    config = js_config(max_deliver=3)
    transport = FakeTaskTransport(config)
    monitor = js.ExhaustionMonitor(database, transport, config, max_candidates=4)
    for sequence in range(1, 20):
        assert monitor.offer(advisory(sequence, 3)) is True
    assert monitor.pending == 4, "the candidate set must stay bounded"
    # Duplicates collapse onto the same sequence rather than growing the set.
    for _ in range(5):
        monitor.offer(advisory(19, 3))
    assert monitor.pending == 4


def test_the_monitor_settles_exhausted_commands_terminally(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config(max_deliver=3)
    transport = FakeTaskTransport(config)
    monitor = js.ExhaustionMonitor(database, transport, config, max_candidates=8)
    accepted, payload = accept_command(database)
    transport.messages[1] = payload.encode("utf-8")

    assert monitor.offer(advisory(1, 3)) is True
    settled = run(monitor.drain())
    assert settled == [accepted["command_id"]]
    assert monitor.pending == 0
    command = es.get_command(database.connection, accepted["command_id"])
    assert command["state"] == "exhausted"
    assert database.get_job(accepted["job"]["id"])["status"] == "failed"
    # Terminal-only: no attempt was created and nothing was redelivered.
    assert es.list_attempts(database.connection, accepted["command_id"]) == []
    assert outbox_rows(database)[0]["status"] == dbmod.OUTBOX_DONE
    assert monitor.metrics.exhausted_settled == 1


def test_exhaustion_never_overwrites_a_completed_job(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config(max_deliver=3)
    transport = FakeTaskTransport(config)
    monitor = js.ExhaustionMonitor(database, transport, config)
    accepted, payload = accept_command(database)
    command_id = accepted["command_id"]
    job_id = accepted["job"]["id"]
    transport.messages[1] = payload.encode("utf-8")

    # Complete the Job for real (artifact-backed, J2 commit order).
    begin = es.begin_attempt(
        database,
        command_id=command_id,
        job_id=job_id,
        worker_id="w1",
        incarnation="inc_" + "d" * 32,
        start_request_id="sr_done",
        delivery_count=1,
        redelivered=False,
    )
    files = es.ResultFileStore(tmp_path / "results")
    outcome = es.submit_result(
        database,
        attempt_id=begin.attempt_id,
        file_store=files,
        inline_result_json='{"text":"placeholder","language":"zh","segments":[],"alignment_precision":"none","backend":"synthetic","model":"synthetic-v1","schema_version":"2"}',
    )
    assert outcome.accepted

    monitor.offer(advisory(1, 3))
    assert run(monitor.drain()) == []
    assert database.get_job(job_id)["status"] == "completed"
    assert es.get_command(database.connection, command_id)["state"] == "satisfied"
    assert monitor.metrics.exhaustion_ignored == 1


def test_an_exhaustion_candidate_with_no_readable_command_is_ignored(tmp_path: Path):
    database = open_db(tmp_path)
    config = js_config(max_deliver=3)
    transport = FakeTaskTransport(config)
    monitor = js.ExhaustionMonitor(database, transport, config)
    monitor.offer(advisory(99, 3))
    assert run(monitor.drain()) == []
    assert monitor.metrics.exhaustion_ignored == 1


# --------------------------------------------------------------------------- #
# 8. H1: single active outbox consumer
# --------------------------------------------------------------------------- #


def test_the_single_consumer_guard_fails_closed_when_both_would_run():
    with pytest.raises(js.PublisherConflictError):
        js.assert_single_active_consumer(
            jetstream_publisher_enabled=True, legacy_dispatcher_active=True
        )
    assert js.assert_single_active_consumer(
        jetstream_publisher_enabled=False, legacy_dispatcher_active=True
    ) == js.LEGACY_OUTBOX_CONSUMER
    assert js.assert_single_active_consumer(
        jetstream_publisher_enabled=True, legacy_dispatcher_active=False
    ) == js.JETSTREAM_OUTBOX_CONSUMER
    assert js.assert_single_active_consumer(
        jetstream_publisher_enabled=False, legacy_dispatcher_active=False
    ) == "none"


def test_the_explicit_read_only_deployment_shape_has_no_consumer(tmp_path: Path):
    """J5: with the publisher switched **off explicitly**, nothing consumes.

    The J5 cutover made ``true`` the default, so this shape is no longer "the
    default deployment": it is the deliberate read-only/rollback posture. The
    entrypoint still refuses to present it as a healthy production worker
    (``require_publisher`` gates ``/readyz``), but the configuration itself is
    valid and ``jetstream_config`` still refuses to invent a broker URL.
    """
    settings = config_module.Settings.from_env(
        {
            "STT_HUB_SINGLE_PROCESS": "true",
            "STT_HUB_CLIENT_TOKEN": "placeholder-token",
            "STT_HUB_DB": str(tmp_path / "stt.sqlite3"),
            "STT_HUB_STORAGE": str(tmp_path / "storage"),
            "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.example.invalid",
            "STT_HUB_JS_PUBLISHER_ENABLED": "false",
        }
    )
    assert settings.nats_publisher_enabled is False
    assert settings.nats_url is None
    assert js.active_outbox_consumer(settings, legacy_dispatcher_active=True) == js.LEGACY_OUTBOX_CONSUMER
    with pytest.raises(js.TransportConfigError):
        settings.jetstream_config()


def test_the_j5_default_is_the_publisher_on(tmp_path: Path):
    """J5 default change: an unset switch means "the publisher is the consumer"."""
    settings = config_module.Settings.from_env(
        {
            "STT_HUB_SINGLE_PROCESS": "true",
            "STT_HUB_CLIENT_TOKEN": "placeholder-token",
            "STT_HUB_DB": str(tmp_path / "stt.sqlite3"),
            "STT_HUB_STORAGE": str(tmp_path / "storage"),
            "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.example.invalid",
        }
    )
    assert settings.nats_publisher_enabled is True
    assert js.active_outbox_consumer(settings, legacy_dispatcher_active=False) == (
        js.JETSTREAM_OUTBOX_CONSUMER
    )


# --------------------------------------------------------------------------- #
# 9. Configuration surface and redaction
# --------------------------------------------------------------------------- #


def test_jetstream_settings_round_trip_from_the_environment(tmp_path: Path):
    env = {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": "placeholder-token",
        "STT_HUB_DB": str(tmp_path / "stt.sqlite3"),
        "STT_HUB_STORAGE": str(tmp_path / "storage"),
        "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.example.invalid",
        "STT_HUB_NATS_URL": "nats://broker.example.invalid:4222",
        "STT_HUB_NATS_STREAM": "STT_TASKS_TEST",
        "STT_HUB_NATS_CONSUMER": "worker-test",
        "STT_HUB_NATS_SUBJECT": "stt.test.command",
        "STT_HUB_NATS_MAX_BYTES": "4096",
        "STT_HUB_NATS_MAX_MSGS": "7",
        "STT_HUB_NATS_MAX_AGE_SECONDS": "60",
        "STT_HUB_NATS_DUPLICATE_WINDOW_SECONDS": "3",
        "STT_HUB_NATS_MAX_DELIVER": "2",
        "STT_HUB_NATS_ACK_WAIT_SECONDS": "1.5",
        "STT_HUB_NATS_NAK_DELAY_SECONDS": "0.5",
        "STT_HUB_NATS_PUBLISH_TIMEOUT_SECONDS": "0.75",
        "STT_HUB_NATS_CONNECT_TIMEOUT_SECONDS": "0.5",
        "STT_HUB_COMMAND_MAX_BYTES": "512",
        "STT_HUB_OUTBOX_MAX_PENDING": "3",
        "STT_HUB_JS_PUBLISHER_ENABLED": "true",
    }
    settings = config_module.Settings.from_env(env)
    transport = settings.jetstream_config()
    assert transport.stream == "STT_TASKS_TEST"
    assert transport.consumer == "worker-test"
    assert transport.subject == "stt.test.command"
    assert (transport.max_bytes, transport.max_msgs, transport.max_deliver) == (4096, 7, 2)
    assert transport.ack_wait_seconds == 1.5
    assert transport.nak_delay_seconds == 0.5
    assert transport.publish_timeout_seconds == 0.75
    assert transport.command_max_bytes == 512
    assert transport.outbox_max_pending == 3
    assert transport.enabled is True


def test_bad_jetstream_values_refuse_start_up(tmp_path: Path):
    base = {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": "placeholder-token",
        "STT_HUB_DB": str(tmp_path / "stt.sqlite3"),
        "STT_HUB_STORAGE": str(tmp_path / "storage"),
        "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.example.invalid",
    }
    for name, value in (
        ("STT_HUB_NATS_MAX_DELIVER", "0"),
        ("STT_HUB_NATS_MAX_DELIVER", "many"),
        ("STT_HUB_JS_PUBLISHER_ENABLED", "yes"),
        ("STT_HUB_NATS_URL", ""),
    ):
        with pytest.raises(config_module.ConfigError):
            config_module.Settings.from_env({**base, name: value})


def test_the_settings_summary_never_echoes_the_broker_url(tmp_path: Path):
    settings = config_module.Settings.from_env(
        {
            "STT_HUB_SINGLE_PROCESS": "true",
            "STT_HUB_CLIENT_TOKEN": "placeholder-token",
            "STT_HUB_DB": str(tmp_path / "stt.sqlite3"),
            "STT_HUB_STORAGE": str(tmp_path / "storage"),
            "STT_HUB_NYRALEI_BASE_URL": "http://nyralei.example.invalid",
            "STT_HUB_NATS_URL": "nats://transport-user:transport-secret@broker.example.invalid:4222",
        }
    )
    summary = settings.redacted()
    assert summary["nats_url"] == "configured"
    rendered = repr(settings) + json.dumps(summary)
    for secret in ("transport-secret", "transport-user", "broker.example.invalid", "4222"):
        assert secret not in rendered


def test_the_transport_summary_never_echoes_the_broker_url():
    rendered = json.dumps(js_config().redacted())
    assert "configured" in rendered
    for secret in ("transport-secret", "transport-user", "broker.example.invalid", "4222"):
        assert secret not in rendered


# --------------------------------------------------------------------------- #
# 10. Log and metric redaction
# --------------------------------------------------------------------------- #


def test_log_lines_carry_no_url_token_payload_or_path(tmp_path: Path, caplog: pytest.LogCaptureFixture):
    database = open_db(tmp_path)
    config = js_config()
    pub, transport, metrics = publisher(database, config)
    accept_command(database)
    transport.failures.append(APIError(err_code=10077, description="insufficient storage"))
    with caplog.at_level(logging.DEBUG, logger="stt_hub.jetstream"):
        run(pub.publish_due(now=1.0))
        transport.failures.append(ConnectionClosedError("nats://transport-user:transport-secret@broker.example.invalid:4222"))
        run(pub.publish_due(now=2.0))
    text = "\n".join(record.getMessage() for record in caplog.records)
    assert "publish_deferred" in text
    for leaked in (
        "transport-secret",
        "transport-user",
        "broker.example.invalid",
        "nats://",
        "insufficient storage",
        "inputs/placeholder-1",
        "stt.command",
        str(tmp_path),
    ):
        assert leaked not in text, f"log leak: {leaked}"
    assert metrics.snapshot()["capacity_rejected"] == 1


def test_redact_fields_is_total_and_hash_only_for_bytes():
    assert js.redact_fields({"url": "nats://h:4222", "payload": "text"}) == {}
    assert js.redact_fields({"command_id": "cmd_ab", "count": 2, "elapsed_ms": 1.5}) == {
        "command_id": "cmd_ab",
        "count": 2,
        "elapsed_ms": 1.5,
    }
    assert js.redact_fields({"hash": b"body"})["hash"].startswith("sha256:")
    assert js.redact_fields({"reason": "x" * 100})["reason"] == "<redacted:long>"
    assert js.redact_fields({"stream": object()})["stream"] == "<object>"


def test_metrics_are_counters_only():
    snapshot = js.TransportMetrics(published=3).snapshot()
    assert set(snapshot) == {
        "published",
        "duplicates",
        "retried",
        "capacity_rejected",
        "invalid",
        "skipped",
        "paused",
        "exhausted_settled",
        "exhaustion_ignored",
        "acked",
        "naked",
        "renewed",
        "held",
        "fetched",
    }
    assert all(isinstance(value, int) for value in snapshot.values())


# --------------------------------------------------------------------------- #
# 11. Declaration drift is a refusal
# --------------------------------------------------------------------------- #


def _stream_info(**overrides: Any) -> Any:
    fields = {
        "max_msgs": 100,
        "max_bytes": 1_048_576,
        "max_age": 3600.0,
        "discard": "new",
        "subjects": ["stt.tasks.command"],
    }
    fields.update(overrides)
    return SimpleNamespace(config=SimpleNamespace(**fields))


def test_a_mismatched_stream_declaration_is_refused():
    config = js_config()
    transport = js.NatsTaskTransport(config)
    transport._verify_stream(_stream_info())
    for field, value in (
        ("max_msgs", 5),
        ("max_bytes", 1),
        ("max_age", 60.0),
        ("discard", "old"),
        ("subjects", ["something.else"]),
    ):
        with pytest.raises(js.TransportConfigError):
            transport._verify_stream(_stream_info(**{field: value}))


def test_a_mismatched_consumer_declaration_is_refused():
    config = js_config(max_deliver=3, ack_wait_seconds=2.0, max_ack_pending=1)
    transport = js.NatsTaskTransport(config)
    good = SimpleNamespace(
        config=SimpleNamespace(
            max_deliver=3,
            max_ack_pending=1,
            ack_wait=2.0,
            filter_subject="stt.tasks.command",
        )
    )
    transport._verify_consumer(good)
    for field, value in (
        ("max_deliver", 9),
        ("max_ack_pending", 5),
        ("ack_wait", 30.0),
        ("filter_subject", "other.subject"),
    ):
        fields = {
            "max_deliver": 3,
            "max_ack_pending": 1,
            "ack_wait": 2.0,
            "filter_subject": "stt.tasks.command",
        }
        fields[field] = value
        with pytest.raises(js.TransportConfigError):
            transport._verify_consumer(SimpleNamespace(config=SimpleNamespace(**fields)))


def test_transport_operations_before_connect_are_refused():
    transport = js.NatsTaskTransport(js_config())
    with pytest.raises(js.TransportNotReadyError):
        run(transport.ensure_stream())


# --------------------------------------------------------------------------- #
# 12. H1: nothing in the production start-up path activates the publisher
# --------------------------------------------------------------------------- #


def test_the_jetstream_publisher_is_activated_by_the_j5_target_path_only():
    """J5 re-scope: the publisher **is** the target consumer, and only there.

    J3's version of this test asserted the pre-cutover shape: no production
    module might mention the transport at all. J5 is the atomic cutover that
    changes that, so the assertion is re-scoped to the post-cutover facts:

    * the entrypoint (``asgi.py``) activates the publisher **through settings**
      and asks for the legacy dispatcher to be off;
    * the command publisher is constructed and run by ``server/app.py`` (the
      process's one outbox consumer), which is the only production module allowed
      to name the transport;
    * the legacy consumer modules (``outbox.py``/``dispatcher.py``/
      ``reconciler.py``) and the public intake module stay free of it, so the
      two consumers cannot be wired together by accident.
    """
    watched = [
        SRC_ROOT / "server" / "outbox.py",
        SRC_ROOT / "dispatcher.py",
        SRC_ROOT / "reconciler.py",
        SRC_ROOT / "server" / "intake.py",
    ]
    forbidden = (
        "CommandPublisher",
        "NatsTaskTransport",
        "TaskConsumer",
        "ExhaustionMonitor",
        "nats_publisher_enabled",
        "STT_HUB_JS_PUBLISHER_ENABLED",
        "nats_url",
        "jetstream",
    )
    for path in watched:
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in text, f"{path.name} references {token!r}"

    # The entrypoint's only lever is the setting; it never imports the transport
    # and never requests the legacy dispatcher.
    asgi = (SRC_ROOT / "asgi.py").read_text(encoding="utf-8")
    assert "nats_publisher_enabled" in asgi
    assert "run_dispatcher=False" in asgi
    for token in ("CommandPublisher", "NatsTaskTransport", "TaskConsumer", "jetstream"):
        assert token not in asgi, f"asgi.py references {token!r}"

    # The application module is where the publisher is built and run.
    app_source = (SRC_ROOT / "server" / "app.py").read_text(encoding="utf-8")
    assert "CommandPublisher" in app_source
    assert "NatsTaskTransport" in app_source
    assert "run_publisher" in app_source


def test_the_jetstream_switch_defaults_to_the_publisher_after_j5():
    """J5: the default is the target consumer; off is the explicit posture.

    A default of ``false`` after the cutover would mean a production entrypoint
    with no outbox consumer at all (public create writes ``kind='command'``), so
    the default is asserted positively and the entrypoint's fail-closed
    behaviour is asserted in ``tests/deploy/test_entrypoint.py``.
    """
    text = (SRC_ROOT / "config.py").read_text(encoding="utf-8")
    assert "nats_publisher_enabled=_flag(env, ENV_JS_PUBLISHER_ENABLED, default=True)" in text
    assert "nats_publisher_enabled: bool = True" in text
    asgi = (SRC_ROOT / "asgi.py").read_text(encoding="utf-8")
    assert "require_publisher=True" in asgi
    assert "run_publisher=publisher" in asgi
