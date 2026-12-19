"""J2 storage invariants: the execution-plane store (`docs/program/schema-design.md` §8).

Every test here is a *storage-side* invariant from the J2 handoff checklist, made
falsifiable against ``stt_hub.server.execution_store`` and the 003/004 migrations:
command/attempt durability, begin idempotency and supersede, one active attempt,
the Job+command+outbox transaction, the result commit order (including all four
crash points), and the prohibitions that must hold (no lease/expiry, no second
queue, no DLQ, no scheduler).

Everything is local and offline: temporary SQLite files and artifact directories
under ``tmp_path``, stdlib only, no broker, no GPU, no NAS and no real
credential. Fixture values are synthetic (placeholder locators, literal digests,
``inc_``/``sr_`` identifiers).
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import re
import sqlite3
import threading
from pathlib import Path

import pytest

from stt_hub import contracts as c
from stt_hub.server import db as dbmod
from stt_hub.server import execution_store as es
from stt_hub.server.db import Database, IdempotencyConflictError

MIGRATIONS_DIR = Path(dbmod.__file__).resolve().parent / "migrations"
SRC_ROOT = MIGRATIONS_DIR.parents[1]

CLIENT_ID = "client-alpha"
CLIENT_TOKEN_HASH = "0" * 64

#: Synthetic Worker identity. Not a credential: the single Worker identity and
#: secret are injected by configuration, never stored (schema-design §3.4).
WORKER_ID = "w1"
INCARNATION = "inc_" + "a" * 32


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def canonical_result(text: str = "placeholder") -> str:
    """A valid canonical result document, as canonical JSON text.

    J4-R1-01 put the canonical-shape gate inside the store, shared by the inline
    and artifact paths, so store-level tests must submit a document that really
    is a canonical result (the earlier minimal ``{"text": ...}`` payloads were
    only ever accepted because the store did not check).
    """
    return c.canonical_json(
        c.validate_canonical_result(
            {
                "text": text,
                "language": "zh",
                "segments": [
                    {"text": text, "start": 0.0, "end": 1.0, "speaker": None}
                ],
                "alignment_precision": "segment",
                "backend": "synthetic",
                "model": "synthetic-v1",
                "schema_version": "2",
            }
        )
    )


def open_db(tmp_path: Path, name: str = "execution.sqlite3", **kwargs) -> Database:
    database = Database(tmp_path / name, migrations_dir=MIGRATIONS_DIR, **kwargs)
    database.ensure_client(CLIENT_ID, CLIENT_TOKEN_HASH)
    return database


def accept(
    database: Database,
    *,
    key: str | None = None,
    fingerprint: str | None = None,
    outbox_payload_json: str = '{"schema":"stt.command"}',
    **overrides,
):
    params = {
        "client_id": CLIENT_ID,
        "source_type": "upload",
        "source_locator_json": '{"path":"inputs/placeholder-1"}',
        "model": "whisperx-large-v3",
        "outbox_payload_json": outbox_payload_json,
        "metadata_json": '{"source":"tests"}',
        "filename": "placeholder-source-1",
        "size_bytes": 1234,
        "input_sha256": "a" * 64,
        "language": "zh",
        "idempotency_key": key,
        "request_fingerprint": fingerprint,
    }
    params.update(overrides)
    return es.accept_command(database, **params)


def begin(
    database: Database,
    accepted,
    *,
    worker_id: str = WORKER_ID,
    incarnation: str = INCARNATION,
    start_request_id: str | None = None,
    delivery_count: int = 1,
    redelivered: bool = False,
    command_id: str | None = None,
    job_id: str | None = None,
):
    # A begin key is unique per (worker_id, incarnation, start_request_id), and
    # protocol-v1 requires the Worker to generate a fresh one per begin - so the
    # helper defaults to a key derived from this call's command id rather than a
    # shared literal.
    key = start_request_id or f"sr_{command_id or accepted['command_id']}"
    return es.begin_attempt(
        database,
        command_id=command_id or accepted["command_id"],
        job_id=job_id or accepted["job"]["id"],
        worker_id=worker_id,
        incarnation=incarnation,
        start_request_id=key,
        delivery_count=delivery_count,
        redelivered=redelivered,
    )


def grant(database: Database, tmp_path: Path, **kwargs):
    """Create a Job + command and authorize one attempt; return both.

    Returns ``(accepted, begin_result)``. The common setup for every test that
    needs a *current* attempt.
    """
    accepted = accept(database, key=kwargs.pop("key", None), fingerprint=kwargs.pop("fingerprint", None))
    result = begin(database, accepted, **kwargs)
    return accepted, result


def counts(database: Database) -> dict[str, int]:
    def one(table: str) -> int:
        return int(database.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0])

    return {table: one(table) for table in ("jobs", "execution_commands", "attempts", "outbox", "result_artifacts")}


def command_row(database: Database, command_id: str) -> dict:
    row = database.connection.execute(
        "SELECT * FROM execution_commands WHERE id=?", (command_id,)
    ).fetchone()
    assert row is not None
    return dict(row)


def attempt_row(database: Database, attempt_id: str) -> dict:
    row = database.connection.execute("SELECT * FROM attempts WHERE id=?", (attempt_id,)).fetchone()
    assert row is not None
    return dict(row)


def artifact_rows(database: Database, attempt_id: str) -> list[dict]:
    return [
        dict(row)
        for row in database.connection.execute(
            "SELECT * FROM result_artifacts WHERE attempt_id=? ORDER BY created_at, id", (attempt_id,)
        ).fetchall()
    ]


@pytest.fixture()
def artifacts(tmp_path: Path) -> es.ResultFileStore:
    return es.ResultFileStore(tmp_path / "artifacts")


# --------------------------------------------------------------------------- #
# 1. begin idempotency and identity
# --------------------------------------------------------------------------- #


def test_begin_replay_returns_the_same_attempt_without_a_new_row(tmp_path):
    """B03·begin idempotency: same (worker, incarnation, start_request_id)."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        first = begin(database, accepted)
        assert first.action == "execute" and first.created is True
        before = counts(database)

        # Same key, same command: the replay returns the SAME attempt and writes
        # nothing (this is what makes a Server crash + Worker retry safe).
        replay = begin(database, accepted)
        assert replay.attempt_id == first.attempt_id
        assert replay.created is False
        assert counts(database) == before
        assert len(es.list_attempts(database.connection, accepted["command_id"])) == 1
    finally:
        database.close()


def test_begin_replay_of_a_superseded_attempt_returns_it_but_does_not_revive_it(tmp_path):
    """A replayed attempt id is returned as-is; its state stays ``superseded``.

    Recovery rule (protocol-v1 §4): the idempotent replay answers "this begin was
    already served", not "make this attempt current again". The new delivery owns
    the active slot.
    """
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        old = begin(database, accepted, start_request_id="sr_old")
        new = begin(
            database,
            accepted,
            incarnation="inc_" + "b" * 32,
            start_request_id="sr_new",
        )
        assert new.created is True and new.attempt_id != old.attempt_id

        replay = begin(database, accepted, start_request_id="sr_old", incarnation=INCARNATION)
        assert replay.attempt_id == old.attempt_id
        assert attempt_row(database, old.attempt_id)["state"] == "superseded"
        assert attempt_row(database, new.attempt_id)["state"] == "active"
    finally:
        database.close()


def test_begin_rejects_a_start_request_id_reused_for_another_command(tmp_path):
    """Rule 2 identity check: a reused key may not hand over another command."""
    database = open_db(tmp_path)
    try:
        first = accept(database, key="k1", fingerprint="fp1")
        second = accept(database, key="k2", fingerprint="fp2")
        begin(database, first, start_request_id="sr_shared")

        with pytest.raises(es.AttemptIdentityReusedError) as excinfo:
            begin(database, second, start_request_id="sr_shared")
        assert "start_request_id_reused_for_other_command" in str(excinfo.value)

        # Nothing was created for the second command.
        assert es.list_attempts(database.connection, second["command_id"]) == []
    finally:
        database.close()


def test_begin_requires_delivery_facts_and_refuses_a_missing_one(tmp_path):
    """protocol-v1 §4: missing broker facts are never "the same delivery"."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        for kwargs in ({"delivery_count": None}, {"redelivered": None}):
            with pytest.raises(dbmod.InvalidInputError):
                begin(database, accepted, start_request_id="sr_bad", **kwargs)
        assert counts(database)["attempts"] == 0
    finally:
        database.close()


def test_begin_for_an_unknown_or_mismatched_command_writes_nothing(tmp_path):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        other = accept(database, key="k2", fingerprint="fp2")
        with pytest.raises(dbmod.JobNotFoundError):
            begin(database, accepted, command_id="cmd_" + "0" * 32)
        with pytest.raises(dbmod.InvalidInputError):
            begin(database, accepted, job_id=other["job"]["id"])
        assert counts(database)["attempts"] == 0
    finally:
        database.close()


def test_same_delivery_replay_returns_the_active_attempt(tmp_path):
    """Rule 3: same worker+incarnation and identical delivery facts -> same attempt."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        first = begin(database, accepted, start_request_id="sr_a", delivery_count=2, redelivered=True)
        replay = begin(database, accepted, start_request_id="sr_b", delivery_count=2, redelivered=True)
        assert replay.attempt_id == first.attempt_id
        assert replay.reason == "same_delivery"
        assert counts(database)["attempts"] == 1

        # Different facts are a different delivery: supersede, new active attempt.
        moved = begin(database, accepted, start_request_id="sr_c", delivery_count=3, redelivered=True)
        assert moved.attempt_id != first.attempt_id
        assert attempt_row(database, first.attempt_id)["state"] == "superseded"
        assert attempt_row(database, moved.attempt_id)["state"] == "active"
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 2. at most one active attempt; supersede is one transaction
# --------------------------------------------------------------------------- #


def test_second_active_attempt_is_rejected_by_the_partial_unique_index(tmp_path):
    """B03·at most one active: enforced by the schema, not only by the caller."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        connection = database.connection
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "INSERT INTO attempts (id, command_id, job_id, worker_id, incarnation,"
                " start_request_id, state, broker_redelivered, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?, 'active', 0, ?, ?)",
                (
                    es.new_attempt_id(),
                    accepted["command_id"],
                    accepted["job"]["id"],
                    WORKER_ID,
                    "inc_" + "c" * 32,
                    "sr_manual",
                    dbmod.utc_now_iso(),
                    dbmod.utc_now_iso(),
                ),
            )
        assert counts(database)["attempts"] == 1
        assert attempt_row(database, granted.attempt_id)["state"] == "active"
    finally:
        database.close()


def test_supersede_swaps_the_active_attempt_inside_one_transaction(tmp_path):
    """The old active attempt and the new one never coexist; no writer sees a gap."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        old = begin(database, accepted, start_request_id="sr_1")
        observed: list[tuple[str, str]] = []

        def observer() -> None:
            # Every observation must see exactly one active attempt: a separate
            # connection sees only committed snapshots, and `_write` runs the
            # supersede inside one `BEGIN IMMEDIATE` transaction, so the reader
            # must never catch a half-applied swap (0 or 2 active).
            #
            # It must be a *separate* connection: the store's connection is
            # `isolation_level=None` and shared with the writer thread, so a read
            # on it can straddle the writer's statement scan (a test artifact
            # that once produced a spurious ('active','active') tuple).
            reader = sqlite3.connect(str(database.path), timeout=30.0)
            reader.row_factory = sqlite3.Row
            try:
                for _ in range(50):
                    rows = [
                        row["state"]
                        for row in reader.execute(
                            "SELECT state FROM attempts WHERE command_id=?",
                            (accepted["command_id"],),
                        ).fetchall()
                    ]
                    observed.append(tuple(sorted(rows)))
            finally:
                reader.close()

        # The structural assertion below is the real check: the swap is one
        # transaction, so no interleaving of the two writes is observable.
        thread = threading.Thread(target=observer)
        thread.start()
        new = begin(database, accepted, start_request_id="sr_2", incarnation="inc_" + "d" * 32)
        thread.join(timeout=30)

        assert attempt_row(database, old.attempt_id)["state"] == "superseded"
        assert attempt_row(database, new.attempt_id)["state"] == "active"
        active = database.connection.execute(
            "SELECT count(*) FROM attempts WHERE command_id=? AND state='active'",
            (accepted["command_id"],),
        ).fetchone()[0]
        assert active == 1
        for snapshot in observed:
            assert snapshot.count("active") == 1, snapshot
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 3. skip creates no attempt
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("terminal_state", ["satisfied", "failed", "cancelled", "exhausted"])
def test_begin_skips_a_terminal_command_without_creating_an_attempt(tmp_path, terminal_state):
    """B03·skip: Job terminal or command in the terminal set -> no attempt row."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        database.connection.execute("BEGIN IMMEDIATE")
        database.connection.execute(
            "UPDATE execution_commands SET state=?, settled_at=?, updated_at=? WHERE id=?",
            (terminal_state, dbmod.utc_now_iso(), dbmod.utc_now_iso(), accepted["command_id"]),
        )
        database.connection.execute("COMMIT")

        result = begin(database, accepted)
        assert result.action == "skip"
        assert result.attempt_id is None
        assert counts(database)["attempts"] == 0
    finally:
        database.close()


def test_begin_skips_a_non_terminal_job_whose_command_is_satisfied(tmp_path):
    """The two skip conditions are independent (Job non-terminal, command terminal)."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        database.connection.execute("BEGIN IMMEDIATE")
        database.connection.execute(
            "UPDATE execution_commands SET state='satisfied', updated_at=? WHERE id=?",
            (dbmod.utc_now_iso(), accepted["command_id"]),
        )
        database.connection.execute("COMMIT")
        assert database.get_job(accepted["job"]["id"])["status"] == "queued"

        result = begin(database, accepted)
        assert result.action == "skip" and result.reason == "terminal"
        assert counts(database)["attempts"] == 0
    finally:
        database.close()


@pytest.mark.parametrize("job_status", ["completed", "failed", "cancelled"])
def test_begin_skips_a_terminal_job_even_with_a_live_command(tmp_path, job_status):
    """A terminal Job skips even if the command row is still pending."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        database.connection.execute("BEGIN IMMEDIATE")
        database.connection.execute(
            "UPDATE jobs SET status=?, updated_at=? WHERE id=?",
            (job_status, dbmod.utc_now_iso(), accepted["job"]["id"]),
        )
        database.connection.execute("COMMIT")

        result = begin(database, accepted)
        assert result.action == "skip"
        assert counts(database)["attempts"] == 0
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 4. Job + command + outbox in ONE transaction
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("fail_after", ["job", "command", "outbox"])
def test_accept_is_atomic_across_jobs_command_and_outbox(tmp_path, fail_after):
    """B04·one transaction: a failure at any of the three inserts leaves no row."""
    database = open_db(tmp_path)
    try:
        with pytest.raises(dbmod.StoreError):
            accept(database, _fail_after=fail_after)
        snapshot = counts(database)
        assert snapshot["jobs"] == 0
        assert snapshot["execution_commands"] == 0
        assert snapshot["outbox"] == 0
        # And the client row (written outside this transaction) survives.
        assert database.get_client(CLIENT_ID) is not None
    finally:
        database.close()


def test_concurrent_accept_of_one_key_has_exactly_one_winner(tmp_path):
    """B04·idempotency arbiter: one Job, one command, one publish intent."""
    database = open_db(tmp_path)
    threads = 8
    barrier = threading.Barrier(threads)
    accepted_rows: list = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        barrier.wait(timeout=30)
        outcome = accept(
            database,
            key="same-key",
            fingerprint="same-fingerprint",
            # Each caller prepares its own candidate id; exactly one may persist.
            job_id=f"tr_{index:032x}",
            command_id=f"cmd_{index:032x}",
        )
        with lock:
            accepted_rows.append(outcome)

    try:
        pool = [threading.Thread(target=worker, args=(index,)) for index in range(threads)]
        for thread in pool:
            thread.start()
        for thread in pool:
            thread.join(timeout=60)

        assert len(accepted_rows) == threads
        winners = {row["job"]["id"] for row in accepted_rows}
        assert len(winners) == 1, winners
        assert sum(1 for row in accepted_rows if row["created"]) == 1

        snapshot = counts(database)
        assert snapshot["jobs"] == 1
        assert snapshot["execution_commands"] == 1
        assert snapshot["outbox"] == 1
        # The one publish intent is a command intent pointing at the one command.
        row = database.connection.execute("SELECT kind, command_id FROM outbox").fetchone()
        assert row["kind"] == "command"
        assert row["command_id"] == accepted_rows[0]["command_id"]

        # A reused key with a different fingerprint is refused, writing nothing.
        with pytest.raises(IdempotencyConflictError):
            accept(database, key="same-key", fingerprint="different")
        assert counts(database) == snapshot
    finally:
        database.close()


def test_a_second_command_for_the_same_job_is_rejected_by_the_database(tmp_path):
    """UNIQUE(job_id): a Job can never grow a second logical command."""
    database = open_db(tmp_path)
    try:
        first = accept(database)
        connection = database.connection
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "INSERT INTO execution_commands (id, job_id, state, created_at, updated_at)"
                " VALUES (?,?, 'pending', ?, ?)",
                (es.new_command_id(), first["job"]["id"], dbmod.utc_now_iso(), dbmod.utc_now_iso()),
            )
        assert counts(database)["execution_commands"] == 1

        # And UNIQUE(command_id) on outbox: one publish intent per command.
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "INSERT INTO outbox (id, job_id, kind, payload_json, attempts, status,"
                " created_at, command_id) VALUES (?,?,?,?,0,?,?,?)",
                (
                    "ob_duplicate",
                    first["job"]["id"],
                    "command",
                    "{}",
                    dbmod.OUTBOX_PENDING,
                    dbmod.utc_now_iso(),
                    first["command_id"],
                ),
            )
        assert counts(database)["outbox"] == 1
    finally:
        database.close()


def test_legacy_create_path_is_unchanged_and_still_writes_submit(tmp_path):
    """H1: the public create path still writes ``kind='submit'`` and no command."""
    database = open_db(tmp_path)
    try:
        job = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json='{"path":"inputs/placeholder-1"}',
            model="whisperx-large-v3",
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json='{"command":"submit"}',
            idempotency_key="legacy-key",
            request_fingerprint="legacy-fingerprint",
        )
        row = database.connection.execute(
            "SELECT kind, command_id FROM outbox WHERE job_id=?", (job["id"],)
        ).fetchone()
        assert row["kind"] == "submit"
        assert row["command_id"] is None
        assert database.connection.execute(
            "SELECT count(*) FROM execution_commands WHERE job_id=?", (job["id"],)
        ).fetchone()[0] == 0
    finally:
        database.close()


def test_legacy_dispatcher_retires_a_command_row_and_never_publishes_it(tmp_path):
    """H1 / §8.13: the legacy consumer cannot become a command publisher.

    This pins the *reason* J2 must not wire command creation into the startup
    path: the legacy dispatcher classifies an unknown kind as DONE
    (`unsupported_kind`). It is safe here (an isolated command row) and would be
    silent data loss in production, which is exactly why the J5 cutover is atomic.
    """
    from stt_hub.server.outbox import DONE, ClaimOutcome, OutboxConsumer, OutboxItem

    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        item = OutboxItem(
            {"id": accepted["outbox_id"], "job_id": accepted["job"]["id"],
             "kind": "command", "payload_json": '{"schema":"stt.command"}'},
            database.get_job(accepted["job"]["id"]),
        )
        assert OutboxConsumer.read_retry_plan(item) == ClaimOutcome(
            DONE, "unsupported_kind"
        )
        # The claim query is kind-agnostic, so the row IS claimed; the legacy
        # dispatcher's classification is what retires it - without publishing
        # anything and without touching the command/Job state.
        claimed = database.claim_due_outbox(now=0.0, limit=10)
        assert [row["id"] for row in claimed] == [accepted["outbox_id"]]
        database.complete_outbox(accepted["outbox_id"])
        assert database.connection.execute(
            "SELECT status FROM outbox WHERE id=?", (accepted["outbox_id"],)
        ).fetchone()["status"] == dbmod.OUTBOX_DONE
        # Retirement is confined to the publish bookkeeping: the canonical command
        # is untouched and the Job never started executing.
        assert command_row(database, accepted["command_id"])["state"] == "pending"
        assert database.get_job(accepted["job"]["id"])["status"] == "queued"
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 5. same command id on a publish retry
# --------------------------------------------------------------------------- #


def test_republishing_the_same_command_id_grows_no_rows(tmp_path):
    """B04·same ID: a puback-loss retry reuses the id and only bumps `attempts`."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        before = counts(database)
        payload = database.connection.execute(
            "SELECT payload_json, command_id FROM outbox WHERE id=?", (accepted["outbox_id"],)
        ).fetchone()
        assert payload["command_id"] == accepted["command_id"]

        # The publisher retries the SAME command_id: the durable effect is the
        # publish-attempt counter, never a new command/job/publish intent.
        for _ in range(3):
            database.connection.execute("BEGIN IMMEDIATE")
            database.connection.execute(
                "UPDATE outbox SET attempts=attempts+1, next_attempt_at=? WHERE id=?",
                (0.0, accepted["outbox_id"]),
            )
            database.connection.execute("COMMIT")

        after = counts(database)
        assert after == before
        row = database.connection.execute(
            "SELECT attempts, command_id, payload_json FROM outbox WHERE id=?", (accepted["outbox_id"],)
        ).fetchone()
        assert row["attempts"] == 3
        assert row["command_id"] == accepted["command_id"]
        assert row["payload_json"] == payload["payload_json"], "payload is immutable"
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 6. 003/004 do no data migration
# --------------------------------------------------------------------------- #


def _legacy_database(tmp_path: Path, name: str = "legacy.sqlite3"):
    """A database migrated and populated at 001/002 only, then closed."""
    root = tmp_path / f"migrations_legacy_{name}"
    root.mkdir(parents=True, exist_ok=True)
    for filename in ("001_facade_core.sql", "002_facade_extensions.sql"):
        (root / filename).write_text((MIGRATIONS_DIR / filename).read_text("utf-8"), encoding="utf-8")
    path = tmp_path / name
    database = Database(path, migrations_dir=root)
    try:
        database.ensure_client(CLIENT_ID, CLIENT_TOKEN_HASH)
        terminal = database.create_job(
            client_id=CLIENT_ID,
            source_type="url",
            source_locator_json='{"host":"source.invalid","path":"p"}',
            model="whisperx-large-v3",
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json='{"command":"submit"}',
            idempotency_key="legacy-terminal",
            request_fingerprint="fp-terminal",
        )
        # Walk the legal M1 transition chain to a terminal Job (the legacy
        # facade never wrote `completed` straight from `submitting`).
        database.set_status(terminal["id"], "submitting")
        database.set_status(terminal["id"], "processing")
        database.set_status(terminal["id"], "completed")
        database.record_result(terminal["id"], '{"key":"results/legacy.json"}', "c" * 64)
        database.create_job(
            client_id=CLIENT_ID,
            source_type="garage",
            source_locator_json='{"bucket":"b","key":"k"}',
            model="whisperx-large-v3",
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json='{"command":"submit"}',
            idempotency_key="legacy-open",
            request_fingerprint="fp-open",
        )
    finally:
        database.close()
    return path


def _snapshot(path: Path, tables: tuple[str, ...]) -> dict[str, tuple[list[str], list[tuple]]]:
    """Rows keyed by an explicit column list, so a *new* trailing column does not
    hide a change to the pre-existing ones."""
    connection = sqlite3.connect(str(path))
    connection.row_factory = sqlite3.Row
    try:
        snapshot = {}
        for table in tables:
            columns = [
                row["name"]
                for row in connection.execute(f"PRAGMA table_info('{table}')").fetchall()
            ]
            projection = ", ".join(columns)
            rows = [
                tuple(row)
                for row in connection.execute(
                    f"SELECT {projection} FROM {table} ORDER BY rowid"
                ).fetchall()
            ]
            snapshot[table] = (columns, rows)
        return snapshot
    finally:
        connection.close()


def test_003_and_004_change_no_existing_row_and_create_no_command_for_legacy_jobs(tmp_path):
    """B04·no data migration: legacy rows byte-identical, legacy Jobs have no command."""
    path = _legacy_database(tmp_path)
    tables = ("jobs", "clients", "outbox", "webhook_deliveries")
    before = _snapshot(path, tables)

    upgraded = Database(path, migrations_dir=MIGRATIONS_DIR)
    try:
        assert upgraded.applied_versions() == [1, 2, 3, 4, 5]
        for table, (columns, rows) in before.items():
            projection = ", ".join(columns)
            after = [
                tuple(row)
                for row in upgraded.connection.execute(
                    f"SELECT {projection} FROM {table} ORDER BY rowid"
                ).fetchall()
            ]
            assert after == rows, f"003/004 rewrote a pre-existing row of {table}"
        # The one added column arrives NULL for every pre-existing outbox row
        # (a legacy `submit` row has no command), i.e. it was not back-filled.
        assert upgraded.connection.execute(
            "SELECT count(*) FROM outbox WHERE command_id IS NOT NULL"
        ).fetchone()[0] == 0

        # The legacy non-terminal Job is NOT auto-migrated into the execution plane.
        open_jobs = [
            row["id"]
            for row in upgraded.connection.execute(
                "SELECT id FROM jobs WHERE status NOT IN ('completed','failed','cancelled')"
            ).fetchall()
        ]
        assert open_jobs, "fixture must contain a legacy non-terminal Job"
        for job_id in open_jobs:
            assert upgraded.connection.execute(
                "SELECT count(*) FROM execution_commands WHERE job_id=?", (job_id,)
            ).fetchone()[0] == 0
        # Legacy submit rows stay NULL-command and are not turned into commands.
        for row in upgraded.connection.execute("SELECT kind, command_id FROM outbox").fetchall():
            assert row["kind"] == "submit"
            assert row["command_id"] is None
    finally:
        upgraded.close()


def test_003_and_004_are_append_only_and_contain_no_dml_against_existing_rows(tmp_path):
    """The migration files themselves: DDL + protocol constants, no data migration."""
    for filename in ("003_execution_plane_core.sql", "004_observation_and_artifacts.sql"):
        text = (MIGRATIONS_DIR / filename).read_text(encoding="utf-8")
        sql = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
        lowered = sql.lower()
        for table in ("jobs", "clients", "webhook_deliveries"):
            for statement in ("insert into", "update", "delete from"):
                assert f"{statement} {table}" not in lowered, (filename, statement, table)
        for statement in ("insert into", "update", "delete from"):
            assert f"{statement} outbox" not in lowered, (filename, statement)
        # The only INSERTs are the four protocol_meta version constants.
        assert lowered.count("insert into") == (4 if filename.startswith("003") else 0)
        # And no legacy object is dropped or rewritten.
        assert "drop table" not in lowered
        assert "drop index" not in lowered


# --------------------------------------------------------------------------- #
# 7. only the current attempt may write
# --------------------------------------------------------------------------- #


def test_a_superseded_attempt_cannot_write_progress_complete_or_fail(tmp_path, artifacts):
    """B05·current attempt only: after supersede the old attempt is write-dead."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        old = begin(database, accepted, start_request_id="sr_old")
        new = begin(database, accepted, start_request_id="sr_new", incarnation="inc_" + "e" * 32)
        job_before = database.get_job(accepted["job"]["id"])
        command_before = command_row(database, accepted["command_id"])

        progress = es.report_progress(database, attempt_id=old.attempt_id, progress=0.5)
        assert progress.kind == "stale_attempt"
        result = es.submit_result(
            database, attempt_id=old.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("stale"),
        )
        assert result.kind == "stale_attempt"
        failed = es.fail_attempt(database, attempt_id=old.attempt_id, error_class="pipeline_stalled")
        assert failed.kind == "stale_attempt"

        # No canonical column moved and no artifact row was written.
        job_after = database.get_job(accepted["job"]["id"])
        assert job_after["status"] == job_before["status"]
        assert job_after["result_locator_json"] == job_before["result_locator_json"] is None
        assert job_after["result_sha256"] == job_before["result_sha256"] is None
        assert command_row(database, accepted["command_id"])["state"] == command_before["state"]
        assert attempt_row(database, old.attempt_id)["reported_progress"] is None
        assert artifact_rows(database, old.attempt_id) == []
        assert attempt_row(database, new.attempt_id)["state"] == "active"
    finally:
        database.close()


def test_is_current_attempt_tracks_the_active_slot_and_job_status(tmp_path):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        old = begin(database, accepted, start_request_id="sr_old")
        assert es.is_current_attempt(database, old.attempt_id) is not None

        new = begin(database, accepted, start_request_id="sr_new", incarnation="inc_" + "f" * 32)
        assert es.is_current_attempt(database, old.attempt_id) is None
        assert es.is_current_attempt(database, new.attempt_id) is not None
        assert es.is_current_attempt(database, "att_" + "0" * 32) is None

        # A terminal Job makes even the active attempt non-current for writes.
        database.cancel_job(accepted["job"]["id"])
        assert es.is_current_attempt(database, new.attempt_id) is None
    finally:
        database.close()


def test_progress_is_validated_and_only_recorded_for_the_current_attempt(tmp_path):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        for bad in (-0.1, 1.5, "half", True):
            with pytest.raises(dbmod.InvalidInputError):
                es.report_progress(database, attempt_id=granted.attempt_id, progress=bad)
        assert es.report_progress(database, attempt_id=granted.attempt_id, progress=0.0).kind == "accepted"
        assert attempt_row(database, granted.attempt_id)["reported_progress"] == 0.0
        assert attempt_row(database, granted.attempt_id)["last_activity_at"] is not None
        # Unknown stays unknown: an attempt with no report keeps NULL, never 0.0.
        other = accept(database, key="k2", fingerprint="fp2")
        second = begin(database, other, start_request_id="sr_2")
        assert attempt_row(database, second.attempt_id)["reported_progress"] is None
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 8. result idempotency, conflict and late writes
# --------------------------------------------------------------------------- #


def test_result_commit_moves_job_command_and_attempt_together(tmp_path, artifacts):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        outcome = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("hello"),
        )
        assert outcome.kind == "accepted" and outcome.wrote is True
        job = database.get_job(accepted["job"]["id"])
        assert job["status"] == "completed"
        assert job["result_locator_json"] == outcome.locator_json
        assert job["result_sha256"] == outcome.sha256
        assert command_row(database, accepted["command_id"])["state"] == "satisfied"
        assert attempt_row(database, granted.attempt_id)["state"] == "done"
        # The artifact row is the same-transaction mirror of the Job columns.
        rows = artifact_rows(database, granted.attempt_id)
        assert len(rows) == 1 and rows[0]["state"] == "committed"
        assert rows[0]["storage_locator_json"] == job["result_locator_json"]
        assert rows[0]["sha256"] == job["result_sha256"]
        assert rows[0]["result_schema_version"] == job["result_schema_version"]
    finally:
        database.close()


def test_repeat_with_the_same_hash_is_already_accepted_and_writes_nothing(tmp_path, artifacts):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        first = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("hello"),
        )
        before = counts(database)
        artifact_before = artifact_rows(database, granted.attempt_id)

        repeat = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("hello"),
        )
        assert repeat.kind == "already_accepted"
        assert repeat.wrote is False
        assert repeat.sha256 == first.sha256
        assert counts(database) == before
        assert artifact_rows(database, granted.attempt_id) == artifact_before
    finally:
        database.close()


def test_repeat_with_a_different_hash_is_a_conflict_and_leaves_canonical_state(tmp_path, artifacts):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        first = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("hello"),
        )
        job_before = database.get_job(accepted["job"]["id"])

        conflict = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("different"),
        )
        assert conflict.kind == "conflict_result"
        assert conflict.sha256 == first.sha256
        assert database.get_job(accepted["job"]["id"]) == job_before
        assert len(artifact_rows(database, granted.attempt_id)) == 1
    finally:
        database.close()


def test_a_late_result_after_a_terminal_job_is_refused_without_touching_canonical_state(tmp_path, artifacts):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        database.cancel_job(accepted["job"]["id"])
        job_before = database.get_job(accepted["job"]["id"])

        outcome = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("late"),
        )
        assert outcome.kind == "terminal_job"
        assert outcome.wrote is False
        assert database.get_job(accepted["job"]["id"]) == job_before
        assert artifact_rows(database, granted.attempt_id) == []

        failed = es.fail_attempt(database, attempt_id=granted.attempt_id, error_class="pipeline_stalled")
        assert failed.kind == "terminal_job"
        assert database.get_job(accepted["job"]["id"]) == job_before
    finally:
        database.close()


def test_inline_result_over_the_budget_is_refused_before_any_file_is_written(tmp_path, artifacts):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        oversized = "x" * (es.MAX_INLINE_RESULT_BYTES + 1)
        with pytest.raises(dbmod.InvalidInputError):
            es.submit_result(
                database, attempt_id=granted.attempt_id, file_store=artifacts,
                inline_result_json=oversized,
            )
        assert list((tmp_path / "artifacts").rglob("*")) == []
        assert database.get_job(accepted["job"]["id"])["status"] != "completed"
    finally:
        database.close()


def test_a_staged_upload_is_hash_verified_before_it_becomes_canonical(tmp_path, artifacts):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        staged = artifacts.stage(accepted["job"]["id"], canonical_result("streamed").encode("utf-8"))
        with pytest.raises(dbmod.StoreError):
            es.submit_result(
                database, attempt_id=granted.attempt_id, file_store=artifacts,
                staged_locator_json=staged.locator_json,
                sha256="d" * 64,
                size_bytes=staged.size_bytes,
            )
        assert artifact_rows(database, granted.attempt_id) == []

        outcome = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            staged_locator_json=staged.locator_json,
            sha256=staged.sha256,
            size_bytes=staged.size_bytes,
        )
        assert outcome.kind == "accepted"
        # J5: the commit locator is the **same canonical artifact** with the public
        # artifact block added (the txt/srt renderings of the same document),
        # never a different file.
        assert es.ResultFileStore.locator_key(outcome.locator_json) == (
            es.ResultFileStore.locator_key(staged.locator_json)
        )
        assert es.ResultFileStore.locator_key(outcome.locator_json).endswith(
            f"/{outcome.artifact_id}.json"
        )
        assert "artifacts" in outcome.locator_json
        assert database.get_job(accepted["job"]["id"])["result_sha256"] == staged.sha256
    finally:
        database.close()


def test_staged_rows_of_the_attempt_become_orphans_on_commit(tmp_path, artifacts):
    """§3.5: a staged upload that never became canonical is a retention candidate."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        now = dbmod.utc_now_iso()
        database.connection.execute("BEGIN IMMEDIATE")
        database.connection.execute(
            "INSERT INTO result_artifacts (id, job_id, attempt_id, state, storage_locator_json,"
            " sha256, size_bytes, result_schema_version, created_at)"
            " VALUES (?,?,?, 'staged', ?,?,?, '1', ?)",
            (
                es.new_artifact_id(),
                accepted["job"]["id"],
                granted.attempt_id,
                artifacts.locator_json("results/staged.json"),
                "e" * 64,
                10,
                now,
            ),
        )
        database.connection.execute("COMMIT")

        outcome = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("canonical"),
        )
        assert outcome.kind == "accepted"
        states = sorted(row["state"] for row in artifact_rows(database, granted.attempt_id))
        assert states == ["committed", "orphan"]
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 9. completed implies a committed, hash-matching artifact
# --------------------------------------------------------------------------- #


def test_every_completed_job_has_a_committed_artifact_whose_file_matches(tmp_path, artifacts):
    """B05/B09: no Job is `completed` without a real, hash-matching artifact."""
    database = open_db(tmp_path)
    try:
        for index in range(3):
            accepted = accept(database, key=f"k{index}", fingerprint=f"fp{index}")
            granted = begin(database, accepted, start_request_id=f"sr_{index}")
            outcome = es.submit_result(
                database, attempt_id=granted.attempt_id, file_store=artifacts,
                inline_result_json=canonical_result("job %d" % index),
            )
            assert outcome.kind == "accepted"

        completed = [
            dict(row)
            for row in database.connection.execute(
                "SELECT * FROM jobs WHERE status='completed'"
            ).fetchall()
        ]
        assert len(completed) == 3
        for job in completed:
            assert job["result_locator_json"]
            assert job["result_sha256"]
            assert job["result_schema_version"]
            committed = database.connection.execute(
                "SELECT * FROM result_artifacts WHERE job_id=? AND state='committed'", (job["id"],)
            ).fetchall()
            assert len(committed) == 1, job["id"]
            row = dict(committed[0])
            assert row["storage_locator_json"] == job["result_locator_json"]
            assert row["sha256"] == job["result_sha256"]
            assert row["result_schema_version"] == job["result_schema_version"]
            data = artifacts.read(row["storage_locator_json"], expected_sha256=row["sha256"])
            assert hashlib.sha256(data).hexdigest() == row["sha256"]

        # The negative direction: no completed row exists without an artifact.
        missing = database.connection.execute(
            "SELECT count(*) FROM jobs j WHERE j.status='completed' AND NOT EXISTS ("
            " SELECT 1 FROM result_artifacts a WHERE a.job_id=j.id AND a.state='committed')"
        ).fetchone()[0]
        assert missing == 0
    finally:
        database.close()


def test_a_locator_never_contains_a_presigned_url_or_private_absolute_path(tmp_path, artifacts):
    """C04: the stored locator is a relative key, not an absolute/secret pointer."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        outcome = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("hello"),
        )
        key = es.ResultFileStore.locator_key(outcome.locator_json)
        assert not key.startswith("/")
        assert ".." not in key
        assert "http://" not in outcome.locator_json and "https://" not in outcome.locator_json
        assert "X-Amz" not in outcome.locator_json and "token" not in outcome.locator_json
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 10. the four crash points (protocol-v1 §8 / schema-design §5.2)
# --------------------------------------------------------------------------- #


def test_crash_before_rename_leaves_no_row_and_no_visible_artifact(tmp_path, artifacts):
    """Crash point 1: bytes were still a temp file; nothing durable exists."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        destination = tmp_path / "artifacts" / "results" / accepted["job"]["id"]
        destination.mkdir(parents=True, exist_ok=True)
        temp = destination / "part.tmp"
        temp.write_bytes(b'{"text":"partial"}')

        assert artifact_rows(database, granted.attempt_id) == []
        assert database.get_job(accepted["job"]["id"])["status"] != "completed"
        assert es.is_current_attempt(database, granted.attempt_id) is not None

        # Redelivery re-executes: the new begin supersedes the crashed attempt.
        recovered = begin(database, accepted, start_request_id="sr_retry", delivery_count=2)
        assert attempt_row(database, granted.attempt_id)["state"] == "superseded"
        assert recovered.created is True
    finally:
        database.close()


def test_crash_after_rename_before_commit_leaves_an_orphan_file_no_row(tmp_path, artifacts):
    """Crash point 2: the file is renamed but the short DB transaction never ran."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        staged = artifacts.stage(accepted["job"]["id"], canonical_result("orphan").encode("utf-8"))
        assert staged.path.exists()

        assert artifact_rows(database, granted.attempt_id) == []
        assert database.get_job(accepted["job"]["id"])["status"] == "queued"
        assert es.is_current_attempt(database, granted.attempt_id) is not None

        # Recovery re-executes and overwrites the same job-derived locator.
        recovered = begin(database, accepted, start_request_id="sr_retry", delivery_count=2)
        outcome = es.submit_result(
            database, attempt_id=recovered.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("orphan"),
        )
        assert outcome.kind == "accepted"
        assert outcome.sha256 == staged.sha256
        assert artifacts.exists(outcome.locator_json, expected_sha256=outcome.sha256)
    finally:
        database.close()


def test_crash_after_commit_before_ack_acknowledges_without_re_executing(tmp_path, artifacts):
    """Crash point 3: the commit is durable, so the redelivery must not re-run."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        first = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("committed"),
        )
        attempts_before = counts(database)["attempts"]

        # The broker redelivers because the ACK was lost. `begin` must skip, and
        # a repeated `complete` must be idempotent - never a second execution.
        redelivery = begin(
            database, accepted, start_request_id="sr_redelivery",
            incarnation="inc_" + "9" * 32, delivery_count=2,
        )
        assert redelivery.action == "skip"
        assert counts(database)["attempts"] == attempts_before

        repeat = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("committed"),
        )
        assert repeat.kind == "already_accepted"
        assert repeat.sha256 == first.sha256
        assert artifacts.exists(repeat.locator_json, expected_sha256=repeat.sha256)
    finally:
        database.close()


def test_partial_write_never_produces_a_completed_job(tmp_path, artifacts, monkeypatch):
    """Crash point 4: a failing rename/fsync aborts before the DB transaction."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)

        real_replace = es.os.replace

        def exploding_replace(src, dst):  # pragma: no cover - exercised via monkeypatch
            raise OSError("simulated rename failure")

        monkeypatch.setattr(es.os, "replace", exploding_replace)
        with pytest.raises(OSError):
            es.submit_result(
                database, attempt_id=granted.attempt_id, file_store=artifacts,
                inline_result_json=canonical_result("partial"),
            )
        monkeypatch.setattr(es.os, "replace", real_replace)

        assert artifact_rows(database, granted.attempt_id) == []
        assert database.get_job(accepted["job"]["id"])["status"] != "completed"
        # Whatever temp file was left behind is invisible to every read path.
        assert not artifacts.exists(artifacts.locator_json("results/never.json"))
        assert es.is_current_attempt(database, granted.attempt_id) is not None
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 11. terminal settlement
# --------------------------------------------------------------------------- #


def test_cancel_settles_the_command_in_the_same_transaction(tmp_path):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        assert command_row(database, accepted["command_id"])["state"] == "sent"

        database.cancel_job(accepted["job"]["id"])
        assert database.get_job(accepted["job"]["id"])["status"] == "cancelled"
        settled = command_row(database, accepted["command_id"])
        assert settled["state"] == "cancelled"
        assert settled["settled_at"] is not None
        assert attempt_row(database, granted.attempt_id)["state"] == "superseded"
    finally:
        database.close()


def test_set_status_failed_settles_the_command_for_a_legacy_submit_job(tmp_path):
    """A Job with a command settles on the generic terminal path too."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        database.set_status(accepted["job"]["id"], "submitting")
        database.set_status(accepted["job"]["id"], "failed")
        assert command_row(database, accepted["command_id"])["state"] == "failed"
    finally:
        database.close()


def test_terminal_job_writes_settle_a_legacy_job_without_creating_a_command(tmp_path):
    """No data migration: a legacy Job has no command row, and none appears."""
    database = open_db(tmp_path)
    try:
        job = database.create_job(
            client_id=CLIENT_ID,
            source_type="upload",
            source_locator_json='{"path":"inputs/placeholder-1"}',
            model="whisperx-large-v3",
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json='{"command":"submit"}',
        )
        database.cancel_job(job["id"])
        assert database.connection.execute(
            "SELECT count(*) FROM execution_commands WHERE job_id=?", (job["id"],)
        ).fetchone()[0] == 0
    finally:
        database.close()


def test_no_terminal_job_is_left_with_a_pending_or_sent_command(tmp_path):
    """The settlement invariant, asserted over the whole database at once.

    One Job per terminal path (result / permanent fail / cancel / exhaustion),
    then a single query for the forbidden combination.
    """
    database = open_db(tmp_path)
    try:
        store_for_results = es.ResultFileStore(tmp_path / "artifacts")

        completed = accept(database, key="k1", fingerprint="fp1")
        es.submit_result(
            database, attempt_id=begin(database, completed).attempt_id,
            file_store=store_for_results, inline_result_json=canonical_result("one"),
        )

        failed = accept(database, key="k2", fingerprint="fp2")
        es.fail_attempt(
            database, attempt_id=begin(database, failed).attempt_id,
            error_class="unsupported_option", public_code="unsupported_option",
        )

        cancelled = accept(database, key="k3", fingerprint="fp3")
        begin(database, cancelled)
        database.cancel_job(cancelled["job"]["id"])

        exhausted = accept(database, key="k4", fingerprint="fp4")
        begin(database, exhausted)
        es.settle_exhausted(database, command_id=exhausted["command_id"])

        orphans = database.connection.execute(
            "SELECT j.id, j.status, c.state FROM jobs j"
            " JOIN execution_commands c ON c.job_id=j.id"
            " WHERE j.status IN ('completed','failed','cancelled')"
            " AND c.state NOT IN ('satisfied','failed','cancelled','exhausted')"
        ).fetchall()
        assert [dict(row) for row in orphans] == []

        pairs = {
            row["status"]: row["state"]
            for row in database.connection.execute(
                "SELECT j.status AS status, c.state AS state FROM jobs j"
                " JOIN execution_commands c ON c.job_id=j.id"
            ).fetchall()
        }
        assert pairs == {
            "completed": "satisfied",
            "failed": "failed",
            "cancelled": "cancelled",
        } or pairs == {
            "completed": "satisfied",
            "failed": "exhausted",
            "cancelled": "cancelled",
        }, pairs
    finally:
        database.close()


def test_fail_attempt_is_permanent_and_moves_all_three_rows(tmp_path):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        outcome = es.fail_attempt(
            database,
            attempt_id=granted.attempt_id,
            error_class="unsupported_option",
            public_code="unsupported_option",
            retryable=False,
        )
        assert outcome.kind == "failed"
        job = database.get_job(accepted["job"]["id"])
        assert job["status"] == "failed"
        assert '"unsupported_option"' in job["error_json"]
        assert command_row(database, accepted["command_id"])["state"] == "failed"
        failed_row = attempt_row(database, granted.attempt_id)
        assert failed_row["state"] == "failed"
        assert failed_row["failure_class"] == "unsupported_option"

        # The failure is durable, so a late result is refused as terminal.
        late = es.submit_result(
            database, attempt_id=granted.attempt_id,
            file_store=es.ResultFileStore(tmp_path / "artifacts"),
            inline_result_json=canonical_result("late"),
        )
        assert late.kind == "terminal_job"
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 13. exhaustion settlement must not overwrite a terminal Job
# --------------------------------------------------------------------------- #


def test_exhaustion_settlement_never_overwrites_a_completed_job(tmp_path, artifacts):
    """§4.3/§9: exhaustion only acts on a non-terminal Job."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("done"),
        )
        before = database.get_job(accepted["job"]["id"])
        assert before["status"] == "completed"

        outcome = es.settle_exhausted(database, command_id=accepted["command_id"])
        assert outcome.kind == "already_terminal"
        assert outcome.wrote is False
        after = database.get_job(accepted["job"]["id"])
        assert after["status"] == "completed"
        assert after["error_json"] == before["error_json"] is None
        assert after["result_sha256"] == before["result_sha256"]
        assert command_row(database, accepted["command_id"])["state"] == "satisfied"
        assert attempt_row(database, granted.attempt_id)["state"] == "done"
        # And it creates no attempt: this is a terminal write, not a retry scanner.
        assert counts(database)["attempts"] == 1
    finally:
        database.close()


def test_exhaustion_settlement_fails_a_non_terminal_job_once(tmp_path):
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        begin(database, accepted)
        outcome = es.settle_exhausted(database, command_id=accepted["command_id"])
        assert outcome.kind == "exhausted" and outcome.wrote is True
        job = database.get_job(accepted["job"]["id"])
        assert job["status"] == "failed"
        assert '"upstream_failed"' in job["error_json"]
        assert '"retryable":false' in job["error_json"]
        assert command_row(database, accepted["command_id"])["state"] == "exhausted"

        # Idempotent second settlement: the Job is terminal now, so it is a no-op.
        again = es.settle_exhausted(database, command_id=accepted["command_id"])
        assert again.kind == "already_terminal"
        assert database.get_job(accepted["job"]["id"]) == job
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# 12. prohibition scan (schema + migrations)
# --------------------------------------------------------------------------- #

#: Lease/expiry/second-queue/DLQ/scheduler vocabulary that must not exist as a
#: column, table or index anywhere in the execution plane (§1.2).
FORBIDDEN_SCHEMA_TOKENS = (
    "lease",
    "expires_at",
    "deadline_at",
    "dead_letter",
    "dlq",
    "retry_queue",
    "second_queue",
    "scheduler",
    "time_wheel",
    "fence_token",
    "epoch",
    "takeover",
)


def test_the_execution_plane_declares_no_lease_expiry_queue_or_scheduler(tmp_path):
    database = open_db(tmp_path)
    try:
        connection = database.connection
        ddl = "\n".join(
            (row["sql"] or "").lower()
            for row in connection.execute("SELECT sql FROM sqlite_master").fetchall()
        )
        for token in FORBIDDEN_SCHEMA_TOKENS:
            assert token not in ddl, f"forbidden execution-plane vocabulary: {token}"

        # No column of any 003/004 table is a time-based ownership column.
        for table in ("execution_commands", "attempts", "result_artifacts", "worker_observations"):
            columns = [
                row["name"]
                for row in connection.execute(f"PRAGMA table_info('{table}')").fetchall()
            ]
            for column in columns:
                assert "expire" not in column.lower(), (table, column)
                assert "lease" not in column.lower(), (table, column)

        # No second queue: the only queue-ish table is the pre-existing outbox.
        queue_tables = {
            row["name"]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
        assert queue_tables == {
            "schema_meta", "clients", "jobs", "outbox", "webhook_deliveries",
            "execution_commands", "attempts", "protocol_meta",
            "worker_observations", "result_artifacts",
        }
    finally:
        database.close()


@pytest.mark.parametrize("filename", ["003_execution_plane_core.sql", "004_observation_and_artifacts.sql"])
def test_new_migration_files_contain_no_forbidden_vocabulary(filename):
    text = (MIGRATIONS_DIR / filename).read_text(encoding="utf-8")
    sql = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    lowered = sql.lower()
    for token in FORBIDDEN_SCHEMA_TOKENS:
        assert token not in lowered, f"{filename} declares {token!r}"
    assert "create trigger" not in lowered


def test_the_attempt_state_check_rejects_a_command_only_state(tmp_path):
    """`exhausted` is a command state; the attempts CHECK must not accept it."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        with pytest.raises(sqlite3.IntegrityError):
            database.connection.execute(
                "INSERT INTO attempts (id, command_id, job_id, worker_id, incarnation,"
                " start_request_id, state, broker_redelivered, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?, 'exhausted', 0, ?, ?)",
                (
                    es.new_attempt_id(), accepted["command_id"], accepted["job"]["id"],
                    WORKER_ID, INCARNATION, "sr_bad_state",
                    dbmod.utc_now_iso(), dbmod.utc_now_iso(),
                ),
            )
        with pytest.raises(sqlite3.IntegrityError):
            database.connection.execute(
                "INSERT INTO attempts (id, command_id, job_id, worker_id, incarnation,"
                " start_request_id, state, reported_progress, broker_redelivered,"
                " created_at, updated_at)"
                " VALUES (?,?,?,?,?,?, 'active', 1.5, 0, ?, ?)",
                (
                    es.new_attempt_id(), accepted["command_id"], accepted["job"]["id"],
                    WORKER_ID, INCARNATION, "sr_bad_progress",
                    dbmod.utc_now_iso(), dbmod.utc_now_iso(),
                ),
            )
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# H1: no new command creation on the startup/public path
# --------------------------------------------------------------------------- #


def test_the_store_import_set_is_exactly_the_cutover_surface():
    """J5 re-scope: which modules may reach the execution store, and why.

    J2's version of this test asserted the *pre-cutover* shape: the store was
    reachable only from its own module, ``db.py``'s settlement seam, the J3
    transport and the J4 internal surface, and the public create path was
    required to keep writing ``kind='submit'``. J5 is exactly the atomic cutover
    that changes that, so the assertion is re-scoped to the **post-cutover** fact
    set - and made *stricter* about the things that must not change:

    * the permitted importers are the store, ``db.py`` (function-local settlement
      seam), the transport, the internal surface, ``intake.py`` (public create
      now writes the command in the same Job+outbox transaction) and ``app.py``
      (row-level progress read path, the publisher loop, the readiness check).
      The set stays exact: a new importer is still a deliberate decision that has
      to change this test.
    * **J7 scope decision.** ``operator_api.py`` is added to the permitted set,
      and the justification is unusually narrow: the read-only panel could not
      show a Job's command/attempt/artifact timeline without reading the
      execution plane, and routing those three reads through ``db.py`` would have
      meant a second indirection layer over tables the store already owns. What
      keeps the boundary honest is the assertion added below: the operator module
      may reference **only** the read-only readers, and no writer name may appear
      in it at all. The panel therefore cannot write the execution plane even by
      accident.
    * ``asgi.py`` may switch the publisher on **through settings** but must not
      import the transport, the store, or the legacy dispatcher itself: the
      entrypoint only asks ``create_app`` for the target topology.
    * ``db.py``'s reference stays a function-local import, and the legacy submit
      kind survives only as a documented historical constant - no create path
      writes it any more.
    """
    sources = {
        f"stt_hub/{path.relative_to(SRC_ROOT).as_posix()}": path.read_text(encoding="utf-8")
        for path in sorted(SRC_ROOT.rglob("*.py"))
    }
    assert sources, "expected to scan the package sources"
    store_modules = {name for name in sources if name.endswith("server/execution_store.py")}
    assert len(store_modules) == 1, sorted(store_modules)

    transport_modules = {name for name in sources if name.endswith("server/jetstream.py")}
    assert len(transport_modules) == 1, sorted(transport_modules)
    internal_modules = {name for name in sources if name.endswith("server/internal_api.py")}
    assert len(internal_modules) == 1, sorted(internal_modules)
    allowed = (
        store_modules
        | transport_modules
        | internal_modules
        | {
            name
            for name in sources
            if name.endswith("server/db.py")
            or name.endswith("server/intake.py")
            or name.endswith("server/app.py")
            # J7: the read-only operator panel (readers only - asserted below).
            or name.endswith("operator_api.py")
        }
    )
    for name, text in sources.items():
        if name in allowed:
            continue
        assert "execution_store" not in text, f"{name} references the execution store"

    # J7: the read-only panel reaches the execution store for *reads only*.
    # Pinning which names it may use is what makes the widened allowlist a
    # bounded decision instead of a hole: any writer name appearing here fails.
    operator = sources["stt_hub/operator_api.py"]
    assert "execution_store" in operator
    for writer in (
        "accept_command(",
        "begin_attempt(",
        "report_progress(",
        "submit_result(",
        "stage_result_upload(",
        "complete_uploaded_result(",
        "fail_attempt(",
        "record_publish_ack(",
        "record_worker_observation(",
        "settle_command_for_job_terminal(",
        "settle_exhausted(",
        "require_committed_artifact_for_completion(",
        "ResultFileStore(",
    ):
        assert writer not in operator, f"operator_api must not use {writer}"

    # The J5 target startup path activates the publisher through settings only.
    asgi = sources["stt_hub/asgi.py"]
    assert "nats_publisher_enabled" in asgi
    assert "run_dispatcher=False" in asgi
    for token in ("execution_store", "CommandPublisher", "NatsTaskTransport", "import Dispatcher"):
        assert token not in asgi, f"asgi.py must not reference {token}"

    # The settlement seam in db.py stays a function-local import inside a helper
    # the write callbacks call.
    db_source = next(text for name, text in sources.items() if name.endswith("server/db.py"))
    assert "from stt_hub.server.execution_store import" in db_source
    module_level = [
        line for line in db_source.splitlines() if line.startswith("from stt_hub.server.execution_store")
    ]
    assert module_level == []

    # J5: every public create channel accepts a command in one transaction, and
    # no create path writes the legacy submit kind any more.
    intake = sources["stt_hub/server/intake.py"]
    assert intake.count("accept_command(") >= 3, "all three create channels must accept a command"
    assert "create_job(" not in intake, "no public create path may use the legacy submit writer"
    assert "outbox_kind=" not in intake
    assert 'OUTBOX_KIND_SUBMIT = "submit"' in intake


# --------------------------------------------------------------------------- #
# 004 observation surface: reported facts only, unknown stays NULL
# --------------------------------------------------------------------------- #


def test_worker_observations_are_upserted_and_keep_unknown_as_null(tmp_path):
    """004: one latest-observation row per Worker; no heartbeat time series."""
    database = open_db(tmp_path)
    try:
        first = es.record_worker_observation(
            database,
            worker_id=WORKER_ID,
            incarnation=INCARNATION,
            phase="loading",
            capabilities={"diarization": False},
        )
        assert first["phase"] == "loading"
        assert first["last_seen_at"] is not None
        # Unknown GPU/VRAM is NULL, never 0.
        assert first["gpu_vram_free_bytes"] is None
        assert first["gpu_vram_total_bytes"] is None

        second = es.record_worker_observation(
            database,
            worker_id=WORKER_ID,
            incarnation="inc_" + "1" * 32,
            phase="working",
            capabilities={"diarization": True},
            gpu_vram_free_bytes=0,
            gpu_vram_total_bytes=12288,
            accepting_load=False,
        )
        assert second["incarnation"] == "inc_" + "1" * 32
        assert second["gpu_vram_free_bytes"] == 0
        assert second["accepting_load"] == 0
        rows = database.connection.execute(
            "SELECT count(*) FROM worker_observations WHERE worker_id=?", (WORKER_ID,)
        ).fetchone()[0]
        assert rows == 1, "the table stores the latest observation, not a time series"
    finally:
        database.close()


def test_worker_observation_domains_are_enforced_by_the_schema(tmp_path):
    database = open_db(tmp_path)
    try:
        with pytest.raises(dbmod.InvalidInputError):
            es.record_worker_observation(
                database, worker_id=WORKER_ID, incarnation=INCARNATION, phase="offline"
            )
        with pytest.raises(dbmod.InvalidInputError):
            es.record_worker_observation(
                database,
                worker_id=WORKER_ID,
                incarnation=INCARNATION,
                phase="idle",
                gpu_vram_free_bytes=-1,
            )
        with pytest.raises(dbmod.InvalidInputError):
            es.record_worker_observation(
                database,
                worker_id=WORKER_ID,
                incarnation=INCARNATION,
                phase="idle",
                accepting_load=1,
            )
        # Raw SQL is refused by the CHECK domains, not only by the helper.
        now = dbmod.utc_now_iso()
        with pytest.raises(sqlite3.IntegrityError):
            database.connection.execute(
                "INSERT INTO worker_observations (worker_id, incarnation, phase, updated_at)"
                " VALUES (?,?, 'offline', ?)",
                (WORKER_ID, INCARNATION, now),
            )
        with pytest.raises(sqlite3.IntegrityError):
            database.connection.execute(
                "INSERT INTO worker_observations (worker_id, incarnation, phase,"
                " gpu_vram_free_bytes, updated_at) VALUES (?,?, 'idle', -1, ?)",
                (WORKER_ID, INCARNATION, now),
            )
        assert database.connection.execute(
            "SELECT count(*) FROM worker_observations"
        ).fetchone()[0] == 0
    finally:
        database.close()


def test_command_payload_carries_routing_metadata_only(tmp_path):
    """C02/protocol-v1 §2: no source path, URL, token, bytes or transcript."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        payload_json = es.command_payload_json(
            command_id=accepted["command_id"],
            job_id=accepted["job"]["id"],
            source_type="upload",
            required_capabilities=["word_timestamps"],
            model="whisperx-large-v3",
            language="zh",
        )
        import json as _json

        payload = _json.loads(payload_json)
        assert payload == {
            "schema": "stt.command",
            "protocol_version": "1",
            "command_id": accepted["command_id"],
            "job_id": accepted["job"]["id"],
            "source_type": "upload",
            "required_capabilities": ["word_timestamps"],
            "model": "whisperx-large-v3",
            "language": "zh",
        }
        for forbidden in ("path", "url", "token", "bytes", "transcript", "text"):
            assert forbidden not in payload_json.lower(), forbidden
        # The locator never reaches the message: the Job row keeps it.
        assert "inputs/" not in payload_json
    finally:
        database.close()


def test_artifact_root_refuses_a_locator_that_escapes_it(tmp_path):
    store = es.ResultFileStore(tmp_path / "artifacts")
    for key in ("../outside.json", "results/../../outside.json"):
        with pytest.raises((dbmod.InvalidInputError, dbmod.StoreError)):
            store.read(store.locator_json(key))


# --------------------------------------------------------------------------- #
# J2-R1-01: "completed but no artifact" is impossible on every write path
# --------------------------------------------------------------------------- #


def test_generic_completed_write_is_refused_when_the_job_has_a_command(tmp_path):
    """The generic status path must not complete a new-plane Job.

    J2-R1-01: `set_status(..., 'completed')` knows nothing about results, so for
    a Job with an `execution_commands` row it would produce exactly the state
    protocol-v1 section 8 forbids: `completed` with no committed artifact. The
    guard refuses it inside the write transaction, so nothing is written and the
    command is not settled to `satisfied` either.
    """
    database = open_db(tmp_path)
    try:
        accepted, granted = grant(database, tmp_path)
        job_id = accepted["job"]["id"]
        database.set_status(job_id, "submitting", expected_status="queued")
        database.set_status(job_id, "processing")
        before = counts(database)

        with pytest.raises(es.CompletedWithoutArtifactError):
            database.set_status(job_id, "completed")

        job = database.get_job(job_id)
        assert job["status"] == "processing", "the Job must not become completed"
        assert not job["result_locator_json"]
        assert not job["result_sha256"]
        assert command_row(database, accepted["command_id"])["state"] not in es.COMMAND_TERMINAL_STATES
        assert artifact_rows(database, granted.attempt_id) == []
        assert counts(database) == before, "a refused write must write nothing"
    finally:
        database.close()


def test_generic_completed_write_is_unchanged_for_a_job_without_a_command(tmp_path):
    """A legacy facade Job (no command row) keeps its existing behaviour."""
    database = open_db(tmp_path)
    try:
        job = database.create_job(
            client_id=CLIENT_ID,
            source_type="url",
            source_locator_json='{"host":"source.invalid","path":"p"}',
            model="whisperx-large-v3",
            metadata_json="{}",
            outbox_kind="submit",
            outbox_payload_json='{"command":"submit"}',
        )
        database.set_status(job["id"], "submitting")
        database.set_status(job["id"], "processing")
        database.set_status(job["id"], "completed")
        assert database.get_job(job["id"])["status"] == "completed"
    finally:
        database.close()


def test_the_completion_guard_leaves_the_real_result_commit_working(tmp_path, artifacts):
    """The guard must not block the one legitimate completion path."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        outcome = es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("placeholder"),
        )
        assert outcome.kind == "accepted" and outcome.wrote is True
        job = database.get_job(accepted["job"]["id"])
        assert job["status"] == "completed"
        assert artifact_rows(database, granted.attempt_id)[0]["state"] == "committed"
    finally:
        database.close()


def test_a_completed_job_is_never_missing_its_artifact_across_the_schema(tmp_path, artifacts):
    """The global invariant, asserted over every completion path in this suite."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        es.submit_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            inline_result_json=canonical_result("placeholder"),
        )
        for row in database.connection.execute(
            "SELECT id, result_locator_json, result_sha256 FROM jobs WHERE status='completed'"
        ).fetchall():
            committed = database.connection.execute(
                "SELECT 1 FROM result_artifacts WHERE job_id=? AND state='committed'",
                (row["id"],),
            ).fetchone()
            assert committed is not None, f"completed Job {row['id']} has no committed artifact"
            assert row["result_locator_json"] and row["result_sha256"]
    finally:
        database.close()


# --------------------------------------------------------------------------- #
# J4-R1-01: the artifact path shares the inline path's canonical gate
# --------------------------------------------------------------------------- #

#: Six shapes the inline path already refused. J4-R1-01 was that the artifact
#: path accepted all of them (including non-JSON bytes) because the canonical
#: check lived in the HTTP layer instead of the shared store gate.
_NON_CANONICAL_PAYLOADS = (
    ("not-json", b"this is not json at all"),
    ("json-but-not-object", b'["text"]'),
    ("wrong-schema-version", b'{"text":"t","language":"zh","segments":[],"alignment_precision":"none","backend":"b","model":"m","schema_version":"1"}'),
    ("unknown-top-level-key", b'{"text":"t","language":"zh","segments":[],"alignment_precision":"none","backend":"b","model":"m","schema_version":"2","surprise":1}'),
    ("missing-language", b'{"text":"t","segments":[],"alignment_precision":"none","backend":"b","model":"m","schema_version":"2"}'),
    ("segments-not-a-list", b'{"text":"t","language":"zh","segments":{},"alignment_precision":"none","backend":"b","model":"m","schema_version":"2"}'),
)


@pytest.mark.parametrize("name,payload", _NON_CANONICAL_PAYLOADS, ids=[n for n, _ in _NON_CANONICAL_PAYLOADS])
def test_stage_result_upload_refuses_a_non_canonical_payload(tmp_path, artifacts, name, payload):
    """J4-R1-01: no non-canonical artifact may even be staged on disk."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        with pytest.raises(dbmod.InvalidInputError):
            es.stage_result_upload(
                database, attempt_id=granted.attempt_id, data=payload, file_store=artifacts
            )
        assert artifact_rows(database, granted.attempt_id) == []
        assert database.get_job(accepted["job"]["id"])["status"] != "completed"
        assert not artifacts.exists(
            es.result_locator_json(accepted["job"]["id"], "art_" + "0" * 32)
        )
    finally:
        database.close()


def test_stage_result_upload_accepts_a_canonical_payload(tmp_path, artifacts):
    """The gate must not block the legitimate artifact path."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        staged = es.stage_result_upload(
            database, attempt_id=granted.attempt_id,
            data=canonical_result("streamed").encode("utf-8"), file_store=artifacts,
        )
        assert staged.kind == "staged" and staged.wrote is True
        outcome = es.complete_uploaded_result(
            database, attempt_id=granted.attempt_id, file_store=artifacts,
            artifact_id=staged.artifact_id, sha256=staged.sha256, size_bytes=staged.size_bytes,
        )
        assert outcome.kind == "accepted"
        assert database.get_job(accepted["job"]["id"])["status"] == "completed"
        assert artifact_rows(database, granted.attempt_id)[0]["state"] == "committed"
    finally:
        database.close()


def test_complete_uploaded_result_refuses_a_size_that_does_not_match_the_bytes(tmp_path, artifacts):
    """J4-R1-01: the declared size is checked against the bytes actually stored."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        staged = es.stage_result_upload(
            database, attempt_id=granted.attempt_id,
            data=canonical_result("sized").encode("utf-8"), file_store=artifacts,
        )
        with pytest.raises(dbmod.InvalidInputError):
            es.complete_uploaded_result(
                database, attempt_id=granted.attempt_id, file_store=artifacts,
                artifact_id=staged.artifact_id, sha256=staged.sha256,
                size_bytes=staged.size_bytes + 1,
            )
        assert artifact_rows(database, granted.attempt_id) == []
        assert database.get_job(accepted["job"]["id"])["status"] != "completed"
    finally:
        database.close()


def test_the_store_gate_refuses_a_non_canonical_staged_result_at_commit(tmp_path, artifacts):
    """Defence in depth: even bytes staged outside the gate cannot be committed."""
    database = open_db(tmp_path)
    try:
        accepted = accept(database)
        granted = begin(database, accepted)
        # Bypass `stage_result_upload` (as an on-disk leftover would): write bytes
        # straight into the artifact root, then try to commit them as canonical.
        rogue = artifacts.stage(accepted["job"]["id"], b'{"not":"canonical"}')
        with pytest.raises(dbmod.InvalidInputError):
            es.submit_result(
                database, attempt_id=granted.attempt_id, file_store=artifacts,
                staged_locator_json=rogue.locator_json, sha256=rogue.sha256,
                size_bytes=rogue.size_bytes,
            )
        assert artifact_rows(database, granted.attempt_id) == []
        assert database.get_job(accepted["job"]["id"])["status"] != "completed"
    finally:
        database.close()
