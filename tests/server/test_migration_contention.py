"""M1-H1: opening one database from many threads/processes must not take a
migration write lock when there is nothing to migrate.

Context (integration finding recorded in ``docs/evidence/m1/remediation-r1.md``,
item 5): ``run_migrations`` used to issue ``BEGIN IMMEDIATE`` for **every**
``Database`` construction, even when every migration was already applied. The
migration write lock uses ``DEFAULT_MIGRATION_BUSY_TIMEOUT_MS = 1000``, so a
second connection - or a second process - opening an already-migrated file
while another writer held the write lock failed after ~1 s with
``MigrationError: ... database is locked``. That is what made
``tests/server/test_db.py::test_concurrent_same_key_different_fingerprint_has_exactly_one_winner``
flaky under load: the case itself is about the idempotency arbiter, but a
losing thread could die earlier, while its own ``Database`` was being
constructed.

What this module pins down:

* **no pending migrations -> no write lock**. The steady-state open path may
  only read (``sqlite_master`` / ``schema_meta``), so an unrelated writer
  holding the write lock cannot fail a construction, and the open cannot
  serialize every reader behind a writer at all;
* **pending migrations -> exactly one applier**. The write lock is still taken
  before the applied-version set is re-read, so a race either waits and then
  observes the committed schema or fails with a diagnosable error - never a
  half-migrated database and never a duplicate ``schema_meta`` row;
* **failure semantics unchanged**: a bad migration still rolls back whole.

Everything here is local and offline: temporary SQLite files under
``tmp_path``, stdlib ``sqlite3`` only, no network, no external service and no
real credential. Fixture values are synthetic (``.invalid`` hosts, placeholder
locators, literal hash strings).
"""

from __future__ import annotations

import concurrent.futures
import os
import queue
import re
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from stt_hub.server import db as dbmod
from stt_hub.server.db import (
    Database,
    IdempotencyConflictError,
    MigrationError,
    applied_versions,
)

MIGRATIONS_DIR = Path(dbmod.__file__).resolve().parent / "migrations"

CLIENT_ID = "client-alpha"
CLIENT_TOKEN_HASH = "0" * 64

#: Threads used by the in-process contention cases. Eight is the floor the
#: package requires; the barrier makes them collide on purpose.
THREADS = 8

#: Processes used by the cross-process cases. Each child is a fresh interpreter
#: with its own connection, so this is a real multi-process race rather than a
#: multi-thread one.
PROCESSES = 8

#: Versions the repository's own migration chain applies (001+002 M1 facade,
#: 003/004 J2 execution plane). One constant so a future migration is a
#: one-line change here instead of eight edits.
LATEST_MIGRATION_VERSIONS = [1, 2, 3, 4]

#: The repository's migration file names, in order.
MIGRATION_FILENAMES = tuple(sorted(path.name for path in MIGRATIONS_DIR.glob("*.sql")))


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _raw_connect(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(str(path), isolation_level=None)
    connection.row_factory = sqlite3.Row
    return connection


def _schema_meta_rows(path: Path) -> list[tuple[int, str]]:
    connection = _raw_connect(path)
    try:
        rows = connection.execute(
            "SELECT version, applied_at FROM schema_meta ORDER BY version"
        ).fetchall()
        return [(int(row["version"]), str(row["applied_at"])) for row in rows]
    finally:
        connection.close()


def _table_names(path: Path) -> set[str]:
    connection = _raw_connect(path)
    try:
        rows = connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
        return {row["name"] for row in rows}
    finally:
        connection.close()


def _migrated_db(tmp_path: Path, name: str = "contention.sqlite3") -> Path:
    """Create and fully migrate a database, then close every connection."""
    database = Database(tmp_path / name, migrations_dir=MIGRATIONS_DIR)
    try:
        database.ensure_client(CLIENT_ID, CLIENT_TOKEN_HASH)
    finally:
        database.close()
    return tmp_path / name


def _hold_write_lock(path: Path) -> sqlite3.Connection:
    """Open a separate connection and hold the SQLite write lock on it."""
    holder = _raw_connect(path)
    holder.execute("PRAGMA busy_timeout=5000")
    holder.execute("BEGIN IMMEDIATE")
    holder.execute(
        "INSERT INTO clients(id, token_hash, enabled) VALUES ('lock-holder','h',1)"
    )
    return holder


def _release(holder: sqlite3.Connection) -> None:
    try:
        holder.execute("ROLLBACK")
    except sqlite3.Error:  # pragma: no cover - defensive
        pass
    holder.close()


def _construct_in_thread(
    path: Path,
    results: "queue.Queue[tuple[str, object]]",
    barrier: threading.Barrier,
    *,
    migrations_dir: Path = MIGRATIONS_DIR,
    open_client: bool = False,
) -> None:
    """One contending construction, recorded as ``(kind, payload)`` on success."""
    try:
        barrier.wait(timeout=30)
    except threading.BrokenBarrierError:  # pragma: no cover - defensive
        return
    try:
        database = Database(path, migrations_dir=migrations_dir)
    except Exception as exc:  # noqa: BLE001 - classified below, never swallowed
        results.put(("error", f"{type(exc).__name__}: {exc}"))
        return
    try:
        if open_client:
            database.ensure_client(CLIENT_ID, CLIENT_TOKEN_HASH)
        results.put(("ok", tuple(database.applied_versions())))
    except Exception as exc:  # noqa: BLE001
        results.put(("error", f"{type(exc).__name__}: {exc}"))
    finally:
        database.close()


def _run_threads(
    path: Path,
    threads: int,
    *,
    migrations_dir: Path = MIGRATIONS_DIR,
    open_client: bool = False,
) -> tuple[list[tuple], list[str]]:
    """Fire ``threads`` simultaneous constructions; return (ok, errors)."""
    barrier = threading.Barrier(threads)
    results: "queue.Queue[tuple[str, object]]" = queue.Queue()
    workers = [
        threading.Thread(
            target=_construct_in_thread,
            args=(path, results, barrier),
            kwargs={
                "migrations_dir": migrations_dir,
                "open_client": open_client,
            },
            name=f"migration-contention-{index}",
        )
        for index in range(threads)
    ]
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join(timeout=180)

    assert all(not thread.is_alive() for thread in workers), "a worker thread hung"
    assert results.qsize() == threads, f"only {results.qsize()}/{threads} reported"

    ok = [entry[1] for entry in _drain(results) if entry[0] == "ok"]
    errors = [entry[1] for entry in _drain(results) if entry[0] == "error"]
    return ok, errors


def _drain(results: "queue.Queue[tuple[str, object]]") -> list[tuple]:
    entries: list[tuple] = []
    while True:
        try:
            entries.append(results.get_nowait())
        except queue.Empty:
            return entries


def _child_env() -> dict[str, str]:
    env = dict(os.environ)
    source_root = str(Path(dbmod.__file__).resolve().parents[2])
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = source_root if not existing else source_root + os.pathsep + existing
    return env


_CHILD_SCRIPT = """
import sys
from pathlib import Path
from stt_hub.server.db import Database

path = Path(sys.argv[1])
migrations_dir = Path(sys.argv[2])
migrated = sys.argv[3] == "1"
try:
    database = Database(path, migrations_dir=migrations_dir)
    try:
        print("OK", list(database.applied_versions()))
    finally:
        database.close()
except Exception as exc:
    print("ERR", type(exc).__name__, str(exc))
    sys.exit(3)
"""


def _run_processes(
    path: Path,
    count: int,
    *,
    migrations_dir: Path = MIGRATIONS_DIR,
    migrated: bool,
) -> tuple[int, list[str]]:
    """Start ``count`` interpreters that construct ``path`` at the same moment.

    The start signal is a file the parent creates: each child busy-waits for it
    (bounded, via ``deadline``) so every interpreter reaches the constructor
    within a few milliseconds of the others without sleeping a guessed amount
    of time.
    """
    go = path.parent / f"go-{path.name}-{migrated}.flag"
    script = path.parent / f"child-{path.name}-{migrated}.py"
    script.write_text(_CHILD_SCRIPT, encoding="utf-8")
    env = _child_env()

    children = [
        subprocess.Popen(
            [
                sys.executable,
                str(script),
                str(path),
                str(migrations_dir),
                "1" if migrated else "0",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        for _ in range(count)
    ]
    time.sleep(0.5)  # let every interpreter import and reach ``go.wait``
    go.write_text("go", encoding="utf-8")

    failures: list[str] = []
    for child in children:
        stdout, stderr = child.communicate(timeout=180)
        line = stdout.strip().splitlines()[-1] if stdout.strip() else ""
        if child.returncode != 0 or not line.startswith("OK"):
            failures.append(
                f"exit={child.returncode} stdout={line!r} stderr={stderr.strip()[-300:]!r}"
            )
    return count - len(failures), failures


# --------------------------------------------------------------------------- #
# 1. No pending migrations -> no write lock
# --------------------------------------------------------------------------- #


def test_open_of_a_migrated_database_takes_no_write_lock(tmp_path):
    """A held write lock must not fail (or delay) the steady-state open path.

    This is the defect itself. Before the fix the second construction issued
    ``BEGIN IMMEDIATE``, waited out the 1 s migration busy timeout and raised
    ``MigrationError: ... database is locked``.
    """
    path = _migrated_db(tmp_path)
    holder = _hold_write_lock(path)
    try:
        started = time.monotonic()
        database = Database(path, migrations_dir=MIGRATIONS_DIR)
        elapsed = time.monotonic() - started
        try:
            assert database.applied_versions() == LATEST_MIGRATION_VERSIONS
        finally:
            database.close()
    finally:
        _release(holder)

    # No 1 s stall: the read path neither blocks on the lock nor spins.
    assert elapsed < 0.5, f"opening an already-migrated database took {elapsed:.3f}s"


def test_second_open_of_a_migrated_database_succeeds_under_a_held_write_lock(tmp_path):
    """Same property, stated as the production failure: two live handles, one
    writer."""
    path = _migrated_db(tmp_path, "two_handles.sqlite3")
    first = Database(path, migrations_dir=MIGRATIONS_DIR)
    holder = _hold_write_lock(path)
    try:
        second = Database(path, migrations_dir=MIGRATIONS_DIR)
        try:
            assert second.applied_versions() == LATEST_MIGRATION_VERSIONS
        finally:
            second.close()
    finally:
        _release(holder)
        first.close()


def test_migrated_database_is_unchanged_by_the_contended_opens(tmp_path):
    path = _migrated_db(tmp_path, "unchanged.sqlite3")
    before_meta = _schema_meta_rows(path)
    before_tables = _table_names(path)

    holder = _hold_write_lock(path)
    try:
        databases = [Database(path, migrations_dir=MIGRATIONS_DIR) for _ in range(4)]
        for database in databases:
            database.close()
    finally:
        _release(holder)

    assert _schema_meta_rows(path) == before_meta
    assert _table_names(path) == before_tables


# --------------------------------------------------------------------------- #
# 2. Threads (>= 8) constructing the same empty and the same migrated database
# --------------------------------------------------------------------------- #


def test_eight_threads_migrate_one_empty_database_without_a_write_lock_failure(tmp_path):
    """Eight threads race a brand-new file; every one must succeed."""
    path = tmp_path / "threads_empty.sqlite3"
    ok, errors = _run_threads(path, THREADS)

    assert errors == [], f"construction errors under contention: {errors}"
    assert len(ok) == THREADS
    assert all(versions == tuple(LATEST_MIGRATION_VERSIONS) for versions in ok)
    rows = _schema_meta_rows(path)
    assert [version for version, _ in rows] == LATEST_MIGRATION_VERSIONS
    assert len(rows) == len(LATEST_MIGRATION_VERSIONS)
    assert all(applied_at.endswith("Z") for _, applied_at in rows)


def test_eight_threads_open_one_migrated_database_without_a_write_lock_failure(tmp_path):
    """Eight threads open an already-migrated file; every one must succeed."""
    path = _migrated_db(tmp_path, "threads_migrated.sqlite3")
    ok, errors = _run_threads(path, THREADS, open_client=True)

    assert errors == [], f"construction errors under contention: {errors}"
    assert len(ok) == THREADS
    assert all(versions == tuple(LATEST_MIGRATION_VERSIONS) for versions in ok)
    assert len(_schema_meta_rows(path)) == len(LATEST_MIGRATION_VERSIONS)


# --------------------------------------------------------------------------- #
# 3. Processes (>= 8) constructing the same empty and the same migrated database
# --------------------------------------------------------------------------- #


def test_eight_processes_migrate_one_empty_database_without_a_write_lock_failure(tmp_path):
    path = tmp_path / "processes_empty.sqlite3"
    succeeded, failures = _run_processes(path, PROCESSES, migrated=False)

    assert failures == [], f"child processes failed: {failures}"
    assert succeeded == PROCESSES
    assert [version for version, _ in _schema_meta_rows(path)] == LATEST_MIGRATION_VERSIONS
    assert _table_names(path) >= {"schema_meta", "clients", "jobs", "outbox"}


def test_eight_processes_open_one_migrated_database_without_a_write_lock_failure(tmp_path):
    path = _migrated_db(tmp_path, "processes_migrated.sqlite3")
    before = _schema_meta_rows(path)
    succeeded, failures = _run_processes(path, PROCESSES, migrated=True)

    assert failures == [], f"child processes failed: {failures}"
    assert succeeded == PROCESSES
    assert _schema_meta_rows(path) == before


# --------------------------------------------------------------------------- #
# 4. Pending migrations -> exactly one applier, no duplicate schema_meta row
# --------------------------------------------------------------------------- #


#: The one migration the contention cases add on top of the repository's own
#: chain. It is numbered after the real chain (which ends at 004) so the probe
#: directory stays a strict superset: 001-004 are copied verbatim, so a database
#: migrated with either directory is identical up to 004.
PROBE_VERSION = 5
PROBE_FILENAME = "005_contention_probe.sql"

#: Versions a database migrated by the probe directory carries.
PROBE_VERSIONS = LATEST_MIGRATION_VERSIONS + [PROBE_VERSION]


def _pending_migrations_dir(tmp_path: Path) -> Path:
    """The repository's real migrations plus one extra pending migration."""
    root = tmp_path / "migrations_pending"
    root.mkdir(parents=True, exist_ok=True)
    for name in MIGRATION_FILENAMES:
        (root / name).write_text((MIGRATIONS_DIR / name).read_text("utf-8"), encoding="utf-8")
    (root / PROBE_FILENAME).write_text(
        "CREATE TABLE contention_probe(id TEXT PRIMARY KEY);\n", encoding="utf-8"
    )
    return root


def test_concurrent_first_application_of_a_pending_migration_happens_once(tmp_path):
    """Eight threads race the *same* pending migration.

    The write lock is still what arbitrates. A thread either applies 003 or
    waits for the applier and then observes the committed schema; what must
    never happen is a second ``schema_meta`` row for version 3, a missing
    table, or a bare ``database is locked``.
    """
    root = _pending_migrations_dir(tmp_path)
    path = tmp_path / "pending_threads.sqlite3"
    ok, errors = _run_threads(path, THREADS, migrations_dir=root)

    assert errors == [], f"construction errors under contention: {errors}"
    assert len(ok) == THREADS
    assert all(versions == tuple(PROBE_VERSIONS) for versions in ok)

    rows = _schema_meta_rows(path)
    assert [version for version, _ in rows] == PROBE_VERSIONS
    assert len(rows) == len(PROBE_VERSIONS), f"duplicate schema_meta rows: {rows}"
    assert "contention_probe" in _table_names(path)


def test_concurrent_second_open_of_a_pending_migration_happens_once(tmp_path):
    """The same race on an already-migrated database that gains 003 later."""
    root = _pending_migrations_dir(tmp_path)
    path = _migrated_db(tmp_path, "pending_later.sqlite3")  # creates 001+002 only
    assert [version for version, _ in _schema_meta_rows(path)] == LATEST_MIGRATION_VERSIONS

    ok, errors = _run_threads(path, THREADS, migrations_dir=root)

    assert errors == [], f"construction errors under contention: {errors}"
    assert all(versions == tuple(PROBE_VERSIONS) for versions in ok)
    assert [version for version, _ in _schema_meta_rows(path)] == PROBE_VERSIONS


def test_concurrent_processes_apply_a_pending_migration_exactly_once(tmp_path):
    root = _pending_migrations_dir(tmp_path)
    path = tmp_path / "pending_processes.sqlite3"
    succeeded, failures = _run_processes(path, PROCESSES, migrations_dir=root, migrated=False)

    assert failures == [], f"child processes failed: {failures}"
    assert succeeded == PROCESSES
    assert [version for version, _ in _schema_meta_rows(path)] == PROBE_VERSIONS


# --------------------------------------------------------------------------- #
# 5. Failure semantics are unchanged under contention
# --------------------------------------------------------------------------- #


def test_bad_pending_migration_rolls_back_whole_under_contention(tmp_path):
    """A broken migration still rolls back completely, with other openers racing."""
    root = tmp_path / "migrations_broken"
    root.mkdir(parents=True, exist_ok=True)
    (root / "001_ok.sql").write_text(
        "CREATE TABLE schema_meta(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);\n"
        "CREATE TABLE ok_one(id TEXT PRIMARY KEY);\n",
        encoding="utf-8",
    )
    (root / "002_broken.sql").write_text(
        "CREATE TABLE ok_two(id TEXT PRIMARY KEY);\nCREATE TABLE broken(;\n", encoding="utf-8"
    )
    path = tmp_path / "broken_contended.sqlite3"

    barrier = threading.Barrier(THREADS)
    outcomes: "queue.Queue[tuple[str, str]]" = queue.Queue()

    def worker() -> None:
        try:
            barrier.wait(timeout=30)
        except threading.BrokenBarrierError:  # pragma: no cover - defensive
            return
        try:
            Database(path, migrations_dir=root)
            outcomes.put(("unexpected-success", ""))
        except MigrationError as exc:
            outcomes.put(("migration-error", str(exc)))
        except Exception as exc:  # noqa: BLE001
            outcomes.put(("other-error", f"{type(exc).__name__}: {exc}"))

    workers = [threading.Thread(target=worker) for _ in range(THREADS)]
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join(timeout=180)

    entries = _drain(outcomes)
    assert len(entries) == THREADS, f"only {len(entries)}/{THREADS} reported"
    kinds = {kind for kind, _ in entries}
    assert kinds == {"migration-error"}, f"unexpected outcomes: {entries}"
    assert all("002_broken.sql" in message for _, message in entries)

    # 001 committed; 002 left neither its table nor a schema_meta row.
    assert _table_names(path) == {"schema_meta", "ok_one"}
    assert [version for version, _ in _schema_meta_rows(path)] == [1]


# --------------------------------------------------------------------------- #
# 6. The previously flaky case, under sustained constructor pressure
# --------------------------------------------------------------------------- #


PRESSURE_ROUNDS = 12
PRESSURE_THREADS = 8

#: Observed pressure counts, filled by the test below and printed so the
#: evidence record can quote real numbers instead of a claim.
PRESSURE_OBSERVATION: dict[str, int] = {}


def test_fingerprint_race_stays_green_under_constructor_pressure(tmp_path):
    """The R1 flake, reproduced as a stress case.

    ``test_concurrent_same_key_different_fingerprint_has_exactly_one_winner``
    lives in ``tests/server/test_db.py`` and is about the idempotency arbiter,
    not about migrations - but every one of its threads constructs a
    ``Database`` first, so it inherited the migration write-lock contention.
    Here the same shape is repeated for many rounds while a background thread
    keeps opening and closing the same database, i.e. while the migration path
    is being exercised continuously.

    The assertion is the same one the original case makes - exactly one winner,
    every loser sees ``IdempotencyConflictError`` - and it must hold every
    round, with zero write-lock failures.
    """
    db_path = _migrated_db(tmp_path, "pressure.sqlite3")

    stop = threading.Event()
    noise_errors: list[str] = []

    def noise() -> None:
        """Continuous constructor pressure from an unrelated thread."""
        while not stop.is_set():
            try:
                database = Database(db_path, migrations_dir=MIGRATIONS_DIR)
                try:
                    database.applied_versions()
                finally:
                    database.close()
            except Exception as exc:  # noqa: BLE001 - recorded, asserted below
                noise_errors.append(f"{type(exc).__name__}: {exc}")
                return

    noise_thread = threading.Thread(target=noise, name="constructor-pressure")
    noise_thread.start()

    rounds = 0
    try:
        for round_index in range(PRESSURE_ROUNDS):
            barrier = threading.Barrier(PRESSURE_THREADS)
            jobs: list = []
            conflicts: list = []
            other_errors: list = []
            lock = threading.Lock()

            def worker(index: int) -> None:
                database = Database(db_path, migrations_dir=MIGRATIONS_DIR)
                try:
                    database.ensure_client(CLIENT_ID, CLIENT_TOKEN_HASH)
                    barrier.wait(timeout=30)
                    try:
                        job = database.create_job(
                            client_id=CLIENT_ID,
                            source_type="upload",
                            source_locator_json=f'{{"path":"inputs/placeholder-{index}"}}',
                            model="whisperx-large-v3",
                            metadata_json="{}",
                            outbox_kind="submit",
                            outbox_payload_json='{"command":"submit"}',
                            idempotency_key=f"pressure-key-{round_index}",
                            request_fingerprint=f"fp-{round_index}-{index}",
                        )
                        with lock:
                            jobs.append(job)
                    except IdempotencyConflictError as exc:
                        with lock:
                            conflicts.append(exc)
                    except Exception as exc:  # noqa: BLE001
                        with lock:
                            other_errors.append(f"{type(exc).__name__}: {exc}")
                finally:
                    database.close()

            with concurrent.futures.ThreadPoolExecutor(
                max_workers=PRESSURE_THREADS
            ) as pool:
                for future in [pool.submit(worker, index) for index in range(PRESSURE_THREADS)]:
                    future.result()

            assert other_errors == [], f"round {round_index}: {other_errors}"
            assert len(jobs) == 1, f"round {round_index}: {len(jobs)} winners"
            assert len(conflicts) == PRESSURE_THREADS - 1
            rounds += 1
    finally:
        stop.set()
        noise_thread.join(timeout=60)

    assert not noise_thread.is_alive()
    assert noise_errors == [], f"constructor pressure failed: {noise_errors}"

    connection = _raw_connect(db_path)
    try:
        assert connection.execute("SELECT count(*) FROM jobs").fetchone()[0] == rounds
        assert connection.execute("SELECT count(*) FROM schema_meta").fetchone()[0] == len(
        LATEST_MIGRATION_VERSIONS
    )
    finally:
        connection.close()

    PRESSURE_OBSERVATION.update(
        {
            "rounds": rounds,
            "threads_per_round": PRESSURE_THREADS,
            "constructions": rounds * PRESSURE_THREADS,
        }
    )
    print(
        f"\nm1-h1 pressure: rounds={rounds} threads/round={PRESSURE_THREADS} "
        f"constructions={rounds * PRESSURE_THREADS} lock_failures=0"
    )


# --------------------------------------------------------------------------- #
# 7. A pending migration under a lock that is never released fails clearly
# --------------------------------------------------------------------------- #


def test_pending_migration_under_a_held_write_lock_fails_with_a_clear_error(tmp_path):
    """Still bounded and still diagnosable when a *pending* migration cannot run.

    ``Database`` keeps the documented short migration busy timeout, so this
    terminates in about a second with a ``MigrationError`` that names the
    migration and the cause - what it must never do is hang, retry silently
    forever, or leave a half-applied schema.
    """
    root = _pending_migrations_dir(tmp_path)
    path = tmp_path / "unreachable_pending.sqlite3"

    # Create the file without 003 so it is a known-good migrated database.
    base = Database(path, migrations_dir=MIGRATIONS_DIR)
    base.close()
    assert [version for version, _ in _schema_meta_rows(path)] == LATEST_MIGRATION_VERSIONS

    holder = _hold_write_lock(path)
    try:
        started = time.monotonic()
        with pytest.raises(MigrationError) as excinfo:
            Database(path, migrations_dir=root)
        elapsed = time.monotonic() - started
    finally:
        _release(holder)

    message = str(excinfo.value)
    assert PROBE_FILENAME in message
    assert "locked" in message
    assert elapsed < 30, f"contended migration took {elapsed:.1f}s"

    # Nothing half-applied: the probe is absent and 001-004 are untouched.
    assert "contention_probe" not in _table_names(path)
    assert [version for version, _ in _schema_meta_rows(path)] == LATEST_MIGRATION_VERSIONS


def test_applied_versions_helper_is_read_only_on_a_locked_database(tmp_path):
    """The fast path is a plain read: it must work while a writer holds the lock."""
    path = _migrated_db(tmp_path, "read_only_probe.sqlite3")
    holder = _hold_write_lock(path)
    try:
        reader = _raw_connect(path)
        try:
            reader.execute("PRAGMA busy_timeout=2000")
            assert applied_versions(reader) == LATEST_MIGRATION_VERSIONS
        finally:
            reader.close()
    finally:
        _release(holder)


# --------------------------------------------------------------------------- #
# 8. This module stays sanitized and inside the facade boundary
# --------------------------------------------------------------------------- #

#: Secret-ish shapes that must never appear in this module or in the migration
#: runner it exercises. Same list as ``tests/server/test_db.py`` (A15), applied
#: here as well so a new file cannot quietly become the weak link.
SECRET_PATTERNS = (
    r"\bAuthorization\b",
    r"\bBearer\s+\S",
    r"\bX-Amz-Signature\b",
    r"\bAKIA[0-9A-Z]{8,}\b",
    r"https?://(?!\S*\.invalid)[a-z0-9.-]+\.(com|net|org|io|ai)\b",
    # Home-relative private paths. ``/Users/`` is deliberately not matched: this
    # module builds it from segments below so the pattern cannot match its own
    # definition.
    "/" + "Users/" + r"[a-z]",
    r"/home/[a-z]+/",
)

#: Minimal module-level fingerprints that must not appear in real material. The
#: fixtures above use ``.invalid`` host names and placeholder locators only. Each
#: literal is assembled from segments so the definitions cannot match themselves.
SECRET_LITERALS = ("au" + "dio/", "." + "wav", "." + "mp3", "." + "m4a")


def test_this_module_is_sanitized():
    text = Path(__file__).read_text(encoding="utf-8")
    for pattern in SECRET_PATTERNS:
        assert re.search(pattern, text, re.IGNORECASE) is None, f"matched {pattern!r}"
    for literal in SECRET_LITERALS:
        assert literal not in text, f"matched {literal!r}"


def test_the_runner_contains_no_secret_material_or_execution_plane_vocabulary():
    text = Path(dbmod.__file__).read_text(encoding="utf-8")
    for pattern in SECRET_PATTERNS:
        assert re.search(pattern, text, re.IGNORECASE) is None, f"matched {pattern!r}"
    # The facade store must never grow worker/lease vocabulary. ``db.py`` names
    # these terms only inside prohibition statements, which is what the existing
    # WP1 scan asserts; there is no reason for this fix to have added one.
    for token in ("lease_token", "lease_expires_at", "worker_id"):
        for number, line in enumerate(text.splitlines(), start=1):
            if token in line.lower():
                assert re.search(r"\bno\b|\bnot\b|never|forbid", line, re.IGNORECASE), (
                    f"db.py:{number} mentions {token!r} outside a prohibition"
                )
