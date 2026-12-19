"""M1 facade durable store: SQLite migrations and control-plane persistence.

Scope (docs/m1/prd.md sections 5-6, docs/m1/execution-plan.md WP1):

* This module owns the facade control plane only: clients, canonical jobs,
  idempotency, upstream correlation, result locators and the outbox that
  dispatches a job to Nyralei. It never stores or models Worker state.
* There is deliberately no ``workers`` table, no ``lease_token``,
  ``lease_expires_at`` or ``worker_id`` column, no second queue and no DLQ.
  Nyralei API + Kafka owns worker registration, heartbeats, leases, retries
  and DLQ (AGENTS.md architecture boundary). ``jobs.dispatch_attempts`` counts
  *facade* dispatch/recovery attempts, not upstream Worker attempts.
* Standard library only: ``sqlite3``. No SQLAlchemy, no Alembic, no Redis, no
  Celery, no network access.

Time convention used by every writer in this module (WP1 task contract):

* RFC3339 UTC strings ending in ``Z``: ``created_at``, ``updated_at``,
  ``submit_started_at``, ``submit_acknowledged_at``, ``started_at``,
  ``completed_at``, ``cancelled_at``, ``schema_meta.applied_at``,
  ``outbox.created_at``/``sent_at``.
* Epoch seconds as ``float``: ``reconcile_after``, ``last_observed_at``,
  ``outbox.next_attempt_at``.

Concurrency model: one :class:`Database` owns one connection (single-process
facade, see PRD section 1.1) and serializes **every** access - reads included -
with a :class:`threading.RLock`. Two reasons:

* SQLite never sees overlapping write transactions from this process; every
  write runs in a short explicit ``BEGIN IMMEDIATE`` transaction and rolls back
  on any exception.
* A read that ran outside the lock would share the *same* connection as an
  open write transaction, so between the ``INSERT INTO jobs`` and the ``COMMIT``
  of :meth:`Database.create_job` a concurrent read would observe a job row that
  may still disappear on rollback. Serializing reads with the write lock keeps
  uncommitted state invisible to every caller, which is what A07 ("job and
  submit command in one transaction") promises to *readers*, not only to the
  database file at the end of the transaction.

The cost of read locking is negligible under the M1 single-process assumption
(one facade process, one active dispatcher, no connection pool, no second
connection), so no pool or multi-connection design is introduced here.
"""

from __future__ import annotations

import base64
import binascii
import json
import re
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

from stt_hub.contracts import (
    FACADE_STATES,
    SOURCE_TYPES,
    TERMINAL_STATES,
    canonical_json,
    new_job_id,
    validate_transition,
)

__all__ = [
    "Database",
    "MigrationError",
    "Migration",
    "StoreError",
    "JobNotFoundError",
    "IdempotencyConflictError",
    "UpstreamRequestIdConflictError",
    "InvalidTransitionError",
    "InvalidInputError",
    "InvalidCursorError",
    "OUTBOX_PENDING",
    "OUTBOX_PROCESSING",
    "OUTBOX_DONE",
    "OUTBOX_FAILED",
    "DEFAULT_MIGRATIONS_DIR",
    "discover_migrations",
    "split_sql_statements",
    "run_migrations",
    "applied_versions",
    "utc_now",
    "utc_now_iso",
    "to_iso",
    "job_id_from_cursor",
]

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

#: Busy timeout in milliseconds. Five seconds is the floor required by WP1; it
#: is applied outside any transaction (`PRAGMA busy_timeout`).
BUSY_TIMEOUT_MS = 5000

#: Shorter timeout used only while applying migrations, so a start-up contention
#: surfaces as a clear error instead of a long stall. The steady-state
#: `BUSY_TIMEOUT_MS` is restored before the first request is served.
DEFAULT_MIGRATION_BUSY_TIMEOUT_MS = 1000

#: Outbox item states. `processing` is an in-flight claim by the single
#: dispatcher; it is recovered at process start (never a lease).
OUTBOX_PENDING = "pending"
OUTBOX_PROCESSING = "processing"
OUTBOX_DONE = "done"
OUTBOX_FAILED = "failed"

OUTBOX_STATUSES = frozenset(
    {OUTBOX_PENDING, OUTBOX_PROCESSING, OUTBOX_DONE, OUTBOX_FAILED}
)

DEFAULT_MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"

#: Public list limit contract (PRD 4.3): 1..100 inclusive.
MIN_LIST_LIMIT = 1
MAX_LIST_LIMIT = 100

#: `database is locked` retry budget for the short BEGIN IMMEDIATE write path.
_LOCK_RETRY_ATTEMPTS = 8
_LOCK_RETRY_SLEEP_SECONDS = 0.05

_MIGRATION_RE = re.compile(r"^(?P<version>\d+)_(?P<name>[\w\-]+)\.sql$")

# SQLite in autocommit mode is *not* in a transaction, but a defensive guard
# keeps this helper correct if it is ever called with the default isolation
# level (``sqlite3.Connection.in_transaction`` is the state that matters).
_MIGRATION_LEADING_KEYWORDS = ("BEGIN", "COMMIT", "ROLLBACK", "PRAGMA", "ATTACH", "DETACH", "VACUUM")


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #


class StoreError(RuntimeError):
    """Base class for durable-store failures."""


class MigrationError(StoreError):
    """A migration failed; the database was rolled back and must not start.

    The whole file runs inside one transaction, so a failure means *no* part of
    that migration is visible: there is no half-migrated schema.
    """


class JobNotFoundError(StoreError):
    """The requested job does not exist or is not visible to this client."""


class IdempotencyConflictError(StoreError):
    """`(client_id, idempotency_key)` was reused with a different fingerprint.

    The original job is neither returned nor modified and no new row is
    inserted (PRD section 5).
    """


class UpstreamRequestIdConflictError(StoreError):
    """An upstream request id is already pinned to a different job.

    Upstream correlation is immutable once persisted (PRD section 3); the
    existing row is never overwritten.
    """


class InvalidTransitionError(StoreError):
    """The requested facade state transition is not in the M1 state machine."""


class InvalidInputError(StoreError):
    """A caller passed a value outside the documented store contract."""


class InvalidCursorError(InvalidInputError):
    """The opaque list cursor is malformed."""


# --------------------------------------------------------------------------- #
# Time helpers
# --------------------------------------------------------------------------- #


def utc_now() -> datetime:
    """Current time as an aware UTC datetime."""
    return datetime.now(timezone.utc)


def to_iso(value: datetime | None = None) -> str:
    """RFC3339 UTC string ending in ``Z`` (second precision)."""
    moment = value or utc_now()
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z"
    )


def utc_now_iso() -> str:
    """Timestamp for the RFC3339 columns of a freshly written row."""
    return to_iso()


# --------------------------------------------------------------------------- #
# Migration discovery and statement splitting
# --------------------------------------------------------------------------- #


class Migration:
    """One immutable migration file: numeric version plus ordered statements."""

    __slots__ = ("path", "version", "name", "statements")

    def __init__(self, path: Path, version: int, name: str, statements: Sequence[str]):
        self.path = path
        self.version = version
        self.name = name
        self.statements = tuple(statements)

    def __repr__(self) -> str:  # pragma: no cover - debug helper
        return f"<Migration {self.version:03d}_{self.name} ({len(self.statements)} stmts)>"


def discover_migrations(directory: str | Path) -> list[Migration]:
    """Return migrations from ``directory`` ordered by numeric file prefix.

    Files must be named ``<digits>_<name>.sql``. Duplicate versions are a hard
    error: applying two different files with the same version would make
    ``schema_meta`` ambiguous.
    """
    root = Path(directory)
    if not root.is_dir():
        raise MigrationError(f"migrations directory not found: {root}")

    found: dict[int, Migration] = {}
    for path in sorted(root.glob("*.sql")):
        match = _MIGRATION_RE.match(path.name)
        if match is None:
            raise MigrationError(f"invalid migration file name: {path.name}")
        version = int(match.group("version"))
        if version in found:
            raise MigrationError(
                f"duplicate migration version {version}: "
                f"{found[version].path.name} and {path.name}"
            )
        statements = split_sql_statements(path.read_text(encoding="utf-8"))
        if not statements:
            raise MigrationError(f"migration {path.name} contains no statements")
        found[version] = Migration(path, version, match.group("name"), statements)

    if not found:
        raise MigrationError(f"no migrations found in {root}")
    return [found[version] for version in sorted(found)]


def split_sql_statements(script: str) -> list[str]:
    """Split a SQL script into statements on semicolons.

    ``sqlite3.executescript`` issues an implicit COMMIT before running, which
    would break WP1's "one explicit transaction per migration" rule, so the
    script is split here and executed statement by statement. The splitter is
    SQLite-aware: semicolons and comment markers inside string literals,
    quoted identifiers, ``--`` line comments and ``/* */`` block comments do
    not terminate a statement. Migration files must contain no SQL triggers
    (whose bodies are semicolon-separated blocks); ``run_migrations`` rejects
    any statement containing ``CREATE TRIGGER`` for that reason.
    """
    statements: list[str] = []
    buffer: list[str] = []
    index = 0
    length = len(script)
    quote: str | None = None  # "'", '"' or "`"
    while index < length:
        char = script[index]

        if quote is not None:
            buffer.append(char)
            if char == quote:
                # A doubled quote inside a quoted token is an escape, not a close.
                if index + 1 < length and script[index + 1] == quote:
                    buffer.append(script[index + 1])
                    index += 2
                    continue
                quote = None
            index += 1
            continue

        if char == "-" and script.startswith("--", index):
            newline = script.find("\n", index)
            if newline == -1:
                break
            buffer.append("\n")
            index = newline + 1
            continue

        if char == "/" and script.startswith("/*", index):
            end = script.find("*/", index + 2)
            if end == -1:
                raise MigrationError("unterminated block comment in migration")
            buffer.append(" ")
            index = end + 2
            continue

        if char in ("'", '"', "`"):
            quote = char
            buffer.append(char)
            index += 1
            continue

        if char == ";":
            statements.append("".join(buffer).strip())
            buffer = []
            index += 1
            continue

        if char == "[":
            end = script.find("]", index + 1)
            if end == -1:
                raise MigrationError("unterminated quoted identifier in migration")
            buffer.append(script[index : end + 1])
            index = end + 1
            continue

        buffer.append(char)
        index += 1

    if quote is not None:
        raise MigrationError("unterminated string literal in migration")
    tail = "".join(buffer).strip()
    if tail:
        statements.append(tail)
    return [statement for statement in statements if statement]


# --------------------------------------------------------------------------- #
# Migration runner
# --------------------------------------------------------------------------- #


def applied_versions(connection: sqlite3.Connection) -> list[int]:
    """Return the versions recorded in ``schema_meta``, ascending.

    A database without ``schema_meta`` (fresh file) has no applied versions.
    """
    row = connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='schema_meta'"
    ).fetchone()
    if row is None:
        return []
    rows = connection.execute("SELECT version FROM schema_meta ORDER BY version").fetchall()
    return [int(row[0]) for row in rows]


def run_migrations(
    connection: sqlite3.Connection,
    directory: str | Path = DEFAULT_MIGRATIONS_DIR,
) -> list[tuple[int, str]]:
    """Apply every pending migration in numeric order; return newly applied ones.

    Guarantees:

    * each migration runs in **one explicit transaction** together with its
      ``schema_meta`` row, so a failure can never leave a half-applied schema.
      Every statement of the file plus the ``schema_meta`` insert either commits
      together or not at all;
    * re-running is idempotent - already applied versions are skipped and no
      schema change or duplicate ``schema_meta`` row is produced;
    * PRAGMAs (``journal_mode``, ``busy_timeout``, ``foreign_keys``) are set
      outside transactions by :class:`Database`, never here;
    * **the write lock is only taken when there is something to apply.** The
      already-applied set is first read with a plain, read-only query and the
      function returns immediately when every discovered migration is in it.
      Steady state - opening a database that is already fully migrated - is
      therefore a pure read: it takes no ``BEGIN IMMEDIATE``, cannot fail
      because some other connection holds the write lock, and does not
      serialize every opener behind a writer;
    * **once a lock is needed it is still taken before the authoritative
      read.** A migration that looked pending in the lock-free pre-check is
      re-checked *inside* the ``BEGIN IMMEDIATE`` transaction. That re-read is
      what makes the race correct: a plain read alone saw a stale snapshot and
      reported "nothing applied" even after another connection had committed
      the migration, which then failed on ``table schema_meta already exists``.
      With the write lock held before the authoritative read, a concurrent
      migrator either waits and then observes the committed schema (and applies
      nothing), or fails with a clear ``database is locked``
      :class:`MigrationError`. Exactly one applier wins; no migration is ever
      applied twice.

    Raises :class:`MigrationError` on any failure after rolling back.
    """
    migrations = discover_migrations(directory)

    # Lock-free fast path: read what is already applied without acquiring any
    # write lock. Nothing pending means nothing to do, and a fully migrated
    # database must be openable while another connection holds the write lock.
    applied = set(applied_versions(connection))
    pending = [migration for migration in migrations if migration.version not in applied]
    if not pending:
        return []

    newly_applied: list[tuple[int, str]] = []

    for migration in pending:
        for statement in migration.statements:
            if "CREATE TRIGGER" in statement.upper():
                raise MigrationError(
                    f"migration {migration.path.name} uses CREATE TRIGGER, which the "
                    "statement splitter does not support"
                )

        started = False
        try:
            connection.execute("BEGIN IMMEDIATE")
            started = True
            if migration.version in set(applied_versions(connection)):
                # Another process/caller applied this migration while we waited
                # for the write lock. This authoritative re-read happens inside
                # the transaction on purpose: the lock-free pre-check above may
                # have seen a stale, pre-commit snapshot.
                connection.execute("COMMIT")
                started = False
                continue
            for statement in migration.statements:
                connection.execute(statement)
            connection.execute(
                "INSERT INTO schema_meta(version, applied_at) VALUES (?, ?)",
                (migration.version, utc_now_iso()),
            )
            connection.execute("COMMIT")
            started = False
        except sqlite3.Error as exc:
            if started:
                try:
                    connection.execute("ROLLBACK")
                except sqlite3.Error:  # pragma: no cover - rollback of a dead tx
                    pass
            raise MigrationError(
                f"migration {migration.path.name} failed and was rolled back: {exc}"
            ) from exc
        except Exception:
            if started:
                try:
                    connection.execute("ROLLBACK")
                except sqlite3.Error:  # pragma: no cover - rollback of a dead tx
                    pass
            raise

        newly_applied.append((migration.version, migration.path.name))

    return newly_applied


def _has_execution_commands(connection: sqlite3.Connection) -> bool:
    """True when the 003 execution plane is present on this database.

    J2 appends the execution plane; a database created before it (or a legacy
    deployment that has not migrated yet) has no ``execution_commands`` table, and
    the terminal-settlement step below must be a no-op there rather than a
    ``no such table`` failure. The check is one ``sqlite_master`` lookup inside
    the caller's already-open transaction.
    """
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='execution_commands'"
    ).fetchone()
    return row is not None


def _settle_command_for_terminal_write(
    connection: sqlite3.Connection,
    job_id: str,
    job_status: str,
    *,
    attempt_state: str | None = None,
) -> None:
    """Settle the Job's command in the same transaction as a terminal Job write.

    Invariant (``docs/program/schema-design.md`` section 4.3): no Job may be
    terminal while its execution command is still ``pending``/``sent``. The work
    itself lives in :mod:`stt_hub.server.execution_store`; the import is local
    because that module imports this one, and the helper is deliberately a no-op
    on a database without the 003 execution plane (a legacy facade Job has no
    command row and must not be given one - the no-data-migration boundary).
    """
    if not _has_execution_commands(connection):
        return
    from stt_hub.server.execution_store import (  # local import: module cycle
        settle_command_for_job_terminal,
    )

    settle_command_for_job_terminal(
        connection,
        job_id,
        job_status,
        moment=utc_now_iso(),
        attempt_state=attempt_state,
    )


def _require_committed_artifact_for_completed(
    connection: sqlite3.Connection, job_id: str
) -> None:
    """Guard the generic ``completed`` write against "completed but no artifact".

    Same local-import/no-op-on-legacy-database shape as
    :func:`_settle_command_for_terminal_write`: on a database without the 003
    execution plane there is no command row and nothing to guard, and a Job that
    simply has no command row keeps its existing behaviour.
    """
    if not _has_execution_commands(connection):
        return
    from stt_hub.server.execution_store import (  # local import: module cycle
        require_committed_artifact_for_completion,
    )

    require_committed_artifact_for_completion(connection, job_id)


# --------------------------------------------------------------------------- #
# Cursor helpers
# --------------------------------------------------------------------------- #


def _encode_cursor(created_at: str, job_id: str) -> str:
    raw = f"{created_at}|{job_id}".encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str) -> tuple[str, str]:
    if not isinstance(cursor, str) or not cursor:
        raise InvalidCursorError("cursor must be a non-empty string")
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
        created_at, job_id = raw.split("|", 1)
    except (binascii.Error, UnicodeDecodeError, ValueError) as exc:
        raise InvalidCursorError("cursor is not a valid opaque cursor") from exc
    if not created_at or not job_id:
        raise InvalidCursorError("cursor is not a valid opaque cursor")
    return created_at, job_id


def job_id_from_cursor(cursor: str) -> str:
    """Return the job id a cursor points at (used by store tests and tooling)."""
    return _decode_cursor(cursor)[1]


def _highest_version(connection: sqlite3.Connection) -> int:
    """Lock-free helper backing :meth:`Database.schema_version`.

    It must not call ``Database.applied_versions``: that public method takes the
    store lock, and nested public calls inside a locked read/write callback are
    exactly what the lock discipline forbids (see ``Database._read``).
    """
    versions = applied_versions(connection)
    return versions[-1] if versions else 0


def _observe_pragmas(connection: sqlite3.Connection) -> dict[str, Any]:
    """Lock-free helper backing :meth:`Database.pragmas`."""
    return {
        "journal_mode": connection.execute("PRAGMA journal_mode").fetchone()[0],
        "foreign_keys": connection.execute("PRAGMA foreign_keys").fetchone()[0],
        "busy_timeout": connection.execute("PRAGMA busy_timeout").fetchone()[0],
        "synchronous": connection.execute("PRAGMA synchronous").fetchone()[0],
    }


# --------------------------------------------------------------------------- #
# Database
# --------------------------------------------------------------------------- #


class Database:
    """Durable facade store over a single SQLite connection.

    The facade is deployed as one process with one active dispatcher (PRD
    section 1.1), so one connection guarded by an ``RLock`` is the supported
    model. Writes use short explicit ``BEGIN IMMEDIATE`` transactions. Reads
    take the same lock as writes: the connection is shared, so a read issued
    while a write transaction is open would see uncommitted rows (a job row
    whose outbox insert is about to fail and roll back). Holding the lock for
    reads is what keeps uncommitted state invisible; under the M1
    single-process assumption (no pool, no second connection) the cost is
    negligible, so no connection pool or multi-connection architecture is
    introduced.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        migrations_dir: str | Path = DEFAULT_MIGRATIONS_DIR,
        busy_timeout_ms: int = BUSY_TIMEOUT_MS,
        migration_busy_timeout_ms: int = DEFAULT_MIGRATION_BUSY_TIMEOUT_MS,
        migrate: bool = True,
    ) -> None:
        self.path = Path(path)
        if busy_timeout_ms < BUSY_TIMEOUT_MS:
            raise InvalidInputError(
                f"busy_timeout must be at least {BUSY_TIMEOUT_MS} ms, got {busy_timeout_ms}"
            )
        self.migrations_dir = Path(migrations_dir)
        self.busy_timeout_ms = int(busy_timeout_ms)
        self.migration_busy_timeout_ms = int(migration_busy_timeout_ms)
        self._lock = threading.RLock()

        if str(self.path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(
            str(self.path), check_same_thread=False, isolation_level=None, timeout=30.0
        )
        self._connection.row_factory = sqlite3.Row
        self._apply_pragmas()
        if migrate:
            self.migrate()

    # -- lifecycle ---------------------------------------------------------- #

    @property
    def connection(self) -> sqlite3.Connection:
        """The underlying connection (read-only use in tests and diagnostics)."""
        return self._connection

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def _apply_pragmas(self) -> None:
        """Connection PRAGMAs, always outside any transaction.

        ``PRAGMA busy_timeout`` is applied first because changing the journal
        mode of a fresh file needs the write lock: without the timeout already
        in place, a second process opening the same brand-new database at the
        same moment fails instantly with ``database is locked``.

        Switching the journal mode also *reports* rather than honours a locked
        database: the pragma returns the still-current mode instead of waiting.
        The switch is therefore retried a bounded number of times, and a
        persistent failure is raised so a caller never continues quietly on a
        non-WAL connection.
        """
        connection = self._connection
        connection.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms}")
        connection.execute("PRAGMA foreign_keys=ON")
        if str(self.path) != ":memory:":
            # WAL is persistent and must be requested outside a transaction.
            # Activating WAL on a brand-new file races other first-openers in a
            # way SQLite reports with a bare `database is locked` (see the
            # docstring), so both the exception and a non-'wal' result are
            # retried until the deadline.
            deadline = time.monotonic() + self.busy_timeout_ms / 1000.0
            while True:
                try:
                    journal_mode = connection.execute("PRAGMA journal_mode=WAL").fetchone()[0]
                except sqlite3.OperationalError as exc:
                    if "locked" not in str(exc) or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.02)
                    continue
                if str(journal_mode).lower() == "wal":
                    break
                if time.monotonic() >= deadline:
                    raise StoreError(
                        "could not enable WAL journal mode "
                        f"(journal_mode={journal_mode!r}); another connection holds the database"
                    )
                time.sleep(0.02)
        connection.execute("PRAGMA synchronous=NORMAL")

    def pragmas(self) -> dict[str, Any]:
        """Observed PRAGMA values (used by tests and the evidence record).

        These are connection-level settings, not rows, but the read still takes
        the store lock so that it can never interleave with an open transaction.
        """
        return self._read(_observe_pragmas)

    # -- migrations --------------------------------------------------------- #

    def migrate(self) -> list[tuple[int, str]]:
        """Apply pending migrations; return ``[(version, filename)]``.

        A separate, shorter lock timeout is used than for steady-state writes:
        migrations are a startup step, so contending on the write lock should
        surface quickly as a clear :class:`MigrationError` instead of blocking
        start-up for the full ``busy_timeout``. The previous value is always
        restored, and the PRAGMA is set outside any transaction.

        The PRAGMA only matters when a migration is actually pending.
        :func:`run_migrations` checks the applied-version set with a plain read
        first and returns without touching the write lock when there is nothing
        to apply, so the common case - opening an already-migrated database -
        is unaffected by either timeout.
        """
        with self._lock:
            connection = self._connection
            previous = connection.execute("PRAGMA busy_timeout").fetchone()[0]
            if previous != self.migration_busy_timeout_ms:
                connection.execute(f"PRAGMA busy_timeout={self.migration_busy_timeout_ms}")
            try:
                return run_migrations(connection, self.migrations_dir)
            finally:
                if previous != self.migration_busy_timeout_ms:
                    connection.execute(f"PRAGMA busy_timeout={previous}")

    def applied_versions(self) -> list[int]:
        """Versions recorded in ``schema_meta``, ascending.

        Read under the store lock, so a migration another *thread of this
        process* is applying is not reported as applied before it commits on
        this shared connection. A migration another *process* is committing is
        observed as soon as it commits; the authoritative re-read that decides
        whether to apply happens inside the migration transaction itself
        (:func:`run_migrations`).
        """
        return self._read(lambda connection: applied_versions(connection))

    def schema_version(self) -> int:
        """Highest applied migration version (0 for an unmigrated database)."""
        return self._read(_highest_version)

    # -- transaction plumbing ----------------------------------------------- #

    def _read(self, work: Callable[[sqlite3.Connection], Any]) -> Any:
        """Run the read-only ``work`` under the same lock as writers.

        Reads are serialized with writes **on purpose**: the facade shares one
        connection between the HTTP threads and the dispatcher, so a read that
        bypassed the lock would run inside another thread's open transaction and
        return rows that are not committed yet (a ``create_job`` job row that a
        failing outbox insert then rolls back would briefly look like a real
        Job). Holding the lock makes "job and outbox command in one
        transaction" true for readers as well. M1 is single-process with a
        single dispatcher and no connection pool, so the contention this adds is
        negligible.

        ``work`` must only read and must never call another locking method of
        this class: the lock is reentrant, so a nested call would silently
        succeed while depending on the outer one. Private, lock-free helpers are
        the supported way to share SQL between methods.
        """
        connection = self._connection
        with self._lock:
            return work(connection)

    def _write(self, work: Callable[[sqlite3.Connection], Any]) -> Any:
        """Run ``work`` in one short explicit ``BEGIN IMMEDIATE`` transaction.

        The RLock serializes writers inside the facade process; ``BEGIN
        IMMEDIATE`` takes the SQLite write lock up front so a concurrent writer
        from another connection fails fast (and is retried) instead of
        deadlocking mid-transaction. Any exception rolls the transaction back
        and propagates.

        Like :meth:`_read`, ``work`` must not call another public method of this
        class: do the whole unit of work in one callback and share logic through
        private helpers that take the connection.
        """
        connection = self._connection
        with self._lock:
            for attempt in range(_LOCK_RETRY_ATTEMPTS):
                try:
                    connection.execute("BEGIN IMMEDIATE")
                except sqlite3.OperationalError as exc:
                    if "locked" in str(exc) and attempt + 1 < _LOCK_RETRY_ATTEMPTS:
                        threading.Event().wait(_LOCK_RETRY_SLEEP_SECONDS)
                        continue
                    raise
                break
            else:  # pragma: no cover - defensive
                raise StoreError("could not acquire the SQLite write lock")
            try:
                result = work(connection)
            except BaseException:
                try:
                    connection.execute("ROLLBACK")
                except sqlite3.Error:  # pragma: no cover - connection already broken
                    pass
                raise
            connection.execute("COMMIT")
            return result

    # -- clients ------------------------------------------------------------ #

    def ensure_client(self, client_id: str, token_hash: str, enabled: bool = True) -> dict[str, Any]:
        """Idempotently register (or rotate) a client and return its stored row.

        Semantics:

        * no row for ``client_id`` -> the client is inserted;
        * same ``(id, hash)`` -> no-op, the stored row is returned unchanged;
        * same id, **different** hash -> ``token_hash`` is updated in place (and
          ``enabled`` follows the argument).

        The update path is a trusted start-up configuration path, not an
        HTTP-reachable entry point: the facade calls ``ensure_client`` while
        starting up, from ``STT_HUB_CLIENT_TOKEN`` / the secret file (PRD
        section 9). Without it, rotating that secret would leave the database
        holding the retired hash and the facade would reject every request after
        a restart.

        The client row is updated, never deleted and re-inserted, so its
        primary key survives and every ``jobs.client_id`` foreign key that
        already points at it stays valid. Only the hash is ever stored: the
        plaintext token is never a parameter and never a column (PRD section 5).
        """
        self._require_text(client_id, "client_id")
        self._require_text(token_hash, "token_hash")

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            row = connection.execute(
                "SELECT id, token_hash, enabled FROM clients WHERE id=?", (client_id,)
            ).fetchone()
            if row is None:
                connection.execute(
                    "INSERT INTO clients(id, token_hash, enabled) VALUES (?, ?, ?)",
                    (client_id, token_hash, 1 if enabled else 0),
                )
                return {
                    "id": client_id,
                    "token_hash": token_hash,
                    "enabled": int(bool(enabled)),
                }
            if row["token_hash"] == token_hash and row["enabled"] == int(bool(enabled)):
                return dict(row)
            connection.execute(
                "UPDATE clients SET token_hash=?, enabled=? WHERE id=?",
                (token_hash, 1 if enabled else 0, client_id),
            )
            updated = connection.execute(
                "SELECT id, token_hash, enabled FROM clients WHERE id=?", (client_id,)
            ).fetchone()
            if updated is None:  # pragma: no cover - defensive
                raise StoreError(f"client {client_id!r} disappeared during rotation")
            return dict(updated)

        return self._write(work)

    def get_client_by_token_hash(self, token_hash: str) -> dict[str, Any] | None:
        """Return the client owning ``token_hash``, or ``None``.

        Disabled clients are still returned (with ``enabled`` false) so the
        caller can distinguish 401 from 403.
        """
        if not isinstance(token_hash, str) or not token_hash:
            return None

        def work(connection: sqlite3.Connection) -> dict[str, Any] | None:
            row = connection.execute(
                "SELECT id, token_hash, enabled FROM clients WHERE token_hash=?",
                (token_hash,),
            ).fetchone()
            return dict(row) if row is not None else None

        return self._read(work)

    def get_client(self, client_id: str) -> dict[str, Any] | None:
        """Return the client row for ``client_id``, or ``None``."""

        def work(connection: sqlite3.Connection) -> dict[str, Any] | None:
            row = connection.execute(
                "SELECT id, token_hash, enabled FROM clients WHERE id=?", (client_id,)
            ).fetchone()
            return dict(row) if row is not None else None

        return self._read(work)

    def set_client_enabled(self, client_id: str, enabled: bool) -> None:
        """Enable/disable a client (the `enabled` switch is DB-visible)."""

        def work(connection: sqlite3.Connection) -> None:
            cursor = connection.execute(
                "UPDATE clients SET enabled=? WHERE id=?", (1 if enabled else 0, client_id)
            )
            if cursor.rowcount == 0:
                raise JobNotFoundError(f"unknown client {client_id!r}")

        self._write(work)

    # -- create / read / list ---------------------------------------------- #

    def create_job(
        self,
        *,
        client_id: str,
        source_type: str,
        source_locator_json: str,
        model: str,
        metadata_json: str = "{}",
        outbox_kind: str,
        outbox_payload_json: str,
        filename: str | None = None,
        size_bytes: int | None = None,
        input_sha256: str | None = None,
        language: str | None = None,
        diarize: bool = False,
        min_speakers: int | None = None,
        max_speakers: int | None = None,
        idempotency_key: str | None = None,
        request_fingerprint: str | None = None,
        job_id: str | None = None,
        created_at: str | None = None,
    ) -> dict[str, Any]:
        """Create a job **and** its outbox command in one transaction (A07).

        Idempotency (PRD section 5, A06): the ``jobs_idem`` unique index is the
        arbiter. On an ``IntegrityError`` the existing row for
        ``(client_id, idempotency_key)`` is re-read - a losing concurrent
        writer therefore returns the winner's job instead of raising - and a
        different fingerprint raises :class:`IdempotencyConflictError` without
        inserting anything. Exactly one row can win because SQLite serializes
        the conflicting insert, and the loser's whole transaction (job + outbox)
        is rolled back.
        """
        self._require_text(client_id, "client_id")
        self._require_text(model, "model")
        self._require_text(outbox_kind, "outbox_kind")
        if source_type not in SOURCE_TYPES:
            raise InvalidInputError(f"unknown source_type: {source_type!r}")
        if idempotency_key is not None:
            self._require_text(idempotency_key, "idempotency_key")

        new_id = job_id or new_job_id()
        now = created_at or utc_now_iso()
        outbox_id = "ob_" + new_id[3:]

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            existing = self._idempotent_match(connection, client_id, idempotency_key, request_fingerprint)
            if existing is not None:
                return existing

            try:
                connection.execute(
                    "INSERT INTO jobs ("
                    "id, client_id, idempotency_key, request_fingerprint, source_type,"
                    " source_locator_json, filename, size_bytes, input_sha256, model, language,"
                    " diarize, min_speakers, max_speakers, metadata_json, status, progress,"
                    " created_at, updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'queued',0,?,?)",
                    (
                        new_id,
                        client_id,
                        idempotency_key,
                        request_fingerprint,
                        source_type,
                        source_locator_json,
                        filename,
                        size_bytes,
                        input_sha256,
                        model,
                        language,
                        1 if diarize else 0,
                        min_speakers,
                        max_speakers,
                        metadata_json,
                        now,
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                # Only a `(client_id, idempotency_key)` collision means "another
                # writer won the idempotent race"; anything else (unknown client
                # -> FK violation, duplicate job id, ...) is a genuine error and
                # must not be silently converted into a replay.
                if not self._is_idempotency_conflict(exc):
                    raise StoreError(f"could not persist job: {exc}") from exc
                winner = self._idempotent_match(
                    connection, client_id, idempotency_key, request_fingerprint
                )
                if winner is None:
                    raise StoreError(f"could not persist job: {exc}") from exc
                return winner

            connection.execute(
                "INSERT INTO outbox (id, job_id, kind, payload_json, attempts,"
                " next_attempt_at, status, created_at) VALUES (?,?,?,?,0,?,?,?)",
                (outbox_id, new_id, outbox_kind, outbox_payload_json, 0.0, OUTBOX_PENDING, now),
            )
            return self._job_row(connection, new_id)

        return self._write(work)

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        """Return the job row (unscoped), or ``None``.

        Takes the store lock: a job row written by an as-yet uncommitted
        ``create_job`` transaction is not visible here (see :meth:`_read`).
        """
        return self._read(lambda connection: Database._job_row_or_none(connection, job_id))

    def find_job_by_idempotency_key(
        self, client_id: str, idempotency_key: str | None
    ) -> dict[str, Any] | None:
        """Return the stored job for ``(client_id, idempotency_key)``, if any.

        This is a plain idempotency *lookup*, not the arbiter: a different
        fingerprint is not an error here because a caller may need to read the
        durable request before it can decide. :meth:`create_job` still raises
        :class:`IdempotencyConflictError` on the ``jobs_idem`` unique index,
        which is what makes an application-level "look then write" safe.

        Holds the store lock for exactly one short ``SELECT``: no file I/O and
        no nested store call happens inside it.
        """
        if not isinstance(client_id, str) or not client_id:
            return None
        if not isinstance(idempotency_key, str) or not idempotency_key:
            return None

        def work(connection: sqlite3.Connection) -> dict[str, Any] | None:
            row = connection.execute(
                "SELECT * FROM jobs WHERE client_id=? AND idempotency_key=?",
                (client_id, idempotency_key),
            ).fetchone()
            return dict(row) if row is not None else None

        return self._read(work)

    def count_jobs_by_status(self) -> dict[str, int]:
        """Return ``{status: count}`` for every public status, zero-filled.

        One short locked read with no file or network I/O; used by the metrics
        and readiness paths and by tests that need durable-state counts.
        """
        counts = {state: 0 for state in sorted(FACADE_STATES)}

        def work(connection: sqlite3.Connection) -> list[tuple[str, int]]:
            rows = connection.execute(
                "SELECT status, COUNT(*) AS n FROM jobs GROUP BY status"
            ).fetchall()
            return [(row["status"], int(row["n"])) for row in rows]

        for status, count in self._read(work):
            if status in counts:
                counts[status] += count
        return counts

    def list_dispatchable_jobs(
        self, statuses: Sequence[str], limit: int = 100
    ) -> list[dict[str, Any]]:
        """Jobs in one of ``statuses``, ordered by ``(updated_at, id)``.

        Added by WP5 for the reconciler's scan: it needs "every job that is
        ``submitting`` or ``processing``", which neither ``get_job`` (one id) nor
        ``list_jobs`` (client-scoped, cursor-paged, and requiring a ``client_id``)
        can express. It reads the same ``jobs_dispatch`` index that M1-001
        declares for ``(status, updated_at, id)``, so it adds an access path
        rather than a new query shape - no schema change, no new column, no
        worker/lease vocabulary, and no write.

        Only the four status values in ``FACADE_STATES`` are accepted; anything
        else is an :class:`InvalidInputError`, because a status predicate built
        from an unchecked string is how a caller accidentally reads a set of jobs
        it did not mean to. Like every other read it takes the store lock, so an
        uncommitted job row is never handed out and no lock is held by the
        *caller* afterwards: this method returns a plain list of materialised
        rows.
        """
        wanted = list(statuses)
        if not wanted:
            raise InvalidInputError("at least one status is required")
        for value in wanted:
            if value not in FACADE_STATES:
                raise InvalidInputError(f"unknown status filter: {value!r}")
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise InvalidInputError("limit must be a positive integer")

        placeholders = ",".join("?" for _ in wanted)

        def work(connection: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = connection.execute(
                f"SELECT * FROM jobs WHERE status IN ({placeholders})"
                " ORDER BY updated_at, id LIMIT ?",
                (*wanted, limit),
            ).fetchall()
            return [dict(row) for row in rows]

        return self._read(work)

    def get_job_for_client(self, job_id: str, client_id: str) -> dict[str, Any] | None:
        """Owner-scoped read: another client's job is indistinguishable from a
        missing job (returns ``None``, never a partial/403 leak).

        Locked like every other read, so an in-flight create is invisible.
        """
        if not isinstance(job_id, str) or not job_id:
            return None

        def work(connection: sqlite3.Connection) -> dict[str, Any] | None:
            row = connection.execute(
                "SELECT * FROM jobs WHERE id=? AND client_id=?", (job_id, client_id)
            ).fetchone()
            return dict(row) if row is not None else None

        return self._read(work)

    def list_jobs(
        self,
        client_id: str,
        status: str | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """Client-scoped listing ordered by ``(created_at, id)``.

        Returns ``(rows, next_cursor)``; ``next_cursor`` is ``None`` on the last
        page. The cursor is opaque and keyset-based, so paging never duplicates
        or skips a row even when several jobs share ``created_at``. ``limit``
        must be 1..100 (PRD 4.3). The page is read under the store lock, so it
        reflects only committed rows.
        """
        if not isinstance(limit, int) or isinstance(limit, bool):
            raise InvalidInputError("limit must be an integer")
        if limit < MIN_LIST_LIMIT or limit > MAX_LIST_LIMIT:
            raise InvalidInputError(
                f"limit must be between {MIN_LIST_LIMIT} and {MAX_LIST_LIMIT}, got {limit}"
            )
        if status is not None and status not in FACADE_STATES:
            raise InvalidInputError(f"unknown status filter: {status!r}")

        query = "SELECT * FROM jobs WHERE client_id=?"
        args: list[Any] = [client_id]
        if status is not None:
            query += " AND status=?"
            args.append(status)
        if cursor is not None:
            created_at, job_id = _decode_cursor(cursor)
            query += " AND (created_at > ? OR (created_at = ? AND id > ?))"
            args.extend([created_at, created_at, job_id])
        query += " ORDER BY created_at, id LIMIT ?"
        args.append(limit + 1)

        def work(connection: sqlite3.Connection) -> tuple[list[dict[str, Any]], str | None]:
            rows = connection.execute(query, args).fetchall()
            page = rows[:limit]
            next_cursor = (
                _encode_cursor(page[-1]["created_at"], page[-1]["id"])
                if len(rows) > limit
                else None
            )
            return [dict(row) for row in page], next_cursor

        return self._read(work)

    # -- J7 read-only operator panel ---------------------------------------- #
    #
    # Three cross-client reads for the read-only panel. They are reads only:
    # no writer, no second connection, no second state machine. ``_read`` takes
    # the same lock every other read takes, so a panel page can never observe a
    # job row whose outbox/command insert has not committed.
    #
    # Scope: the panel is an **operator** surface, so it deliberately spans all
    # clients (that is the whole point of the panel). The *owner* scope of the
    # public API is untouched: ``list_jobs``/``get_job_for_client`` remain the
    # only reads a client credential can reach, and nothing here returns a
    # source locator, a filename, an upstream request id, metadata or result
    # content (PRD section 7, B11/B12 redaction).

    def list_jobs_for_operator(
        self,
        status: str | None = None,
        limit: int = 100,
        cursor: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """All jobs, newest first, keyset-paged over ``(created_at, id)``.

        Newest-first is the order a human reading a panel wants, so the keyset
        comparison is reversed relative to :meth:`list_jobs` (``<`` instead of
        ``>``). ``limit`` is bounded by the caller (the operator route clamps it
        to ``Settings.operator_max_jobs``); the store only enforces a sane
        positive integer.
        """
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise InvalidInputError("limit must be a positive integer")
        if status is not None and status not in FACADE_STATES:
            raise InvalidInputError(f"unknown status filter: {status!r}")

        query = "SELECT * FROM jobs"
        args: list[Any] = []
        if status is not None:
            query += " WHERE status=?"
            args.append(status)
        if cursor is not None:
            created_at, job_id = _decode_cursor(cursor)
            clause = "(created_at < ? OR (created_at = ? AND id < ?))"
            query += (" AND " if status is not None else " WHERE ") + clause
            args.extend([created_at, created_at, job_id])
        query += " ORDER BY created_at DESC, id DESC LIMIT ?"
        args.append(limit + 1)

        def work(connection: sqlite3.Connection) -> tuple[list[dict[str, Any]], str | None]:
            rows = connection.execute(query, args).fetchall()
            page = rows[:limit]
            next_cursor = (
                _encode_cursor(page[-1]["created_at"], page[-1]["id"])
                if len(rows) > limit
                else None
            )
            return [dict(row) for row in page], next_cursor

        return self._read(work)

    def list_legacy_jobs(
        self, limit: int = 100, cursor: str | None = None
    ) -> tuple[list[dict[str, Any]], str | None]:
        """Jobs of the **old facade plane**: no ``execution_commands`` row.

        This is the read behind the panel's migration section and the J7
        isolation policy (public-compat-table section 6.6, PRD section 9):

        * a *legacy terminal* job (``completed``/``failed``/``cancelled``) keeps
          its historical query and result-replay semantics untouched;
        * a *legacy non-terminal* job (``queued``/``submitting``/``processing``)
          is presented as historical read-only. It is **not** migrated into the
          new execution queue, **not** automatically failed, and has no
          ``kind='command'`` publish intent, so it can never be published to
          JetStream (003/004 contain no data migration at all).

        The predicate is ``NOT EXISTS (execution_commands)`` rather than a
        status filter, so it stays correct as the legacy plane ages: a job that
        genuinely belongs to the new plane always has exactly one command row
        (``execution_commands_job`` is UNIQUE).
        """
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise InvalidInputError("limit must be a positive integer")

        query = (
            "SELECT * FROM jobs WHERE NOT EXISTS ("
            " SELECT 1 FROM execution_commands WHERE execution_commands.job_id = jobs.id)"
        )
        args: list[Any] = []
        if cursor is not None:
            created_at, job_id = _decode_cursor(cursor)
            query += " AND (created_at < ? OR (created_at = ? AND id < ?))"
            args.extend([created_at, created_at, job_id])
        query += " ORDER BY created_at DESC, id DESC LIMIT ?"
        args.append(limit + 1)

        def work(connection: sqlite3.Connection) -> tuple[list[dict[str, Any]], str | None]:
            rows = connection.execute(query, args).fetchall()
            page = rows[:limit]
            next_cursor = (
                _encode_cursor(page[-1]["created_at"], page[-1]["id"])
                if len(rows) > limit
                else None
            )
            return [dict(row) for row in page], next_cursor

        return self._read(work)

    def count_jobs_by_plane(self) -> dict[str, int]:
        """Job counts split by execution plane and terminality.

        The panel needs one number that tells an operator the honest state of
        the migration:

        * ``new_plane_total`` / ``new_plane_active`` - jobs with an
          ``execution_commands`` row (the target plane);
        * ``legacy_terminal`` - old-plane jobs that are done (query/replay only);
        * ``legacy_nonterminal`` - old-plane jobs that were never migrated.
          These are the ones the J7 policy has to be explicit about: they are
          *not* queued anywhere and never will be.

        One short locked read; no file or network I/O.
        """

        def work(connection: sqlite3.Connection) -> dict[str, int]:
            row = connection.execute(
                "SELECT"
                " COUNT(*) AS total,"
                " SUM(CASE WHEN EXISTS (SELECT 1 FROM execution_commands"
                "   WHERE execution_commands.job_id = jobs.id) THEN 1 ELSE 0 END)"
                "   AS new_plane,"
                " SUM(CASE WHEN status IN ('completed','failed','cancelled')"
                "   THEN 1 ELSE 0 END) AS terminal,"
                " SUM(CASE WHEN status IN ('completed','failed','cancelled') AND NOT EXISTS"
                "   (SELECT 1 FROM execution_commands WHERE execution_commands.job_id = jobs.id)"
                "   THEN 1 ELSE 0 END) AS legacy_terminal"
                " FROM jobs"
            ).fetchone()
            total = int(row["total"] or 0)
            new_plane = int(row["new_plane"] or 0)
            terminal = int(row["terminal"] or 0)
            legacy_terminal = int(row["legacy_terminal"] or 0)
            new_terminal = terminal - legacy_terminal
            legacy_total = total - new_plane
            return {
                "total": total,
                "new_plane_total": new_plane,
                "new_plane_active": new_plane - new_terminal,
                "legacy_total": legacy_total,
                "legacy_terminal": legacy_terminal,
                "legacy_nonterminal": legacy_total - legacy_terminal,
                "terminal_total": terminal,
            }

        return self._read(work)

    def list_cleanup_candidates(self, limit: int = 500) -> list[dict[str, Any]]:
        """Terminal jobs that may be past their retention window (WP7).

        A *candidate* read only: the query filters on the one condition the
        database can answer cheaply and unambiguously - the public status is
        terminal - and deliberately does **not** filter on age, because the
        retention windows live in configuration and differ per artifact class.

        Ordered oldest-first by ``updated_at`` so a bounded scan makes progress
        across passes instead of re-reading the same head of the table forever.
        """
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise InvalidInputError("limit must be a positive integer")

        def work(connection: sqlite3.Connection) -> list[dict[str, Any]]:
            rows = connection.execute(
                "SELECT * FROM jobs WHERE status IN (?, ?, ?)"
                " ORDER BY updated_at, id LIMIT ?",
                ("completed", "failed", "cancelled", int(limit)),
            ).fetchall()
            return [dict(row) for row in rows]

        return self._read(work)

    def mark_result_cleaned(self, job_id: str, locator_json: str) -> dict[str, Any]:
        """Record that a terminal job's stored content was reclaimed (WP7).

        Writes **only** the result locator: the job row, its status, its
        timestamps and its upstream correlation are all left exactly as they
        were (PRD section 9 keeps the row after cleanup). The status guard is a
        hard refusal rather than a no-op, because this is the one write in the
        store that happens *after* a job is finished and it must never be able to
        touch a job the state machine can still move.
        """
        self._require_text(locator_json, "locator_json")

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            row = self._require_job(connection, job_id)
            if row["status"] not in TERMINAL_STATES:
                raise InvalidTransitionError(
                    f"job {job_id} is {row['status']!r}; refusing to mark an "
                    "active job as cleaned"
                )
            connection.execute(
                "UPDATE jobs SET result_locator_json=?, updated_at=? WHERE id=?",
                (locator_json, utc_now_iso(), job_id),
            )
            return self._job_row(connection, job_id)

        return self._write(work)

    # -- upstream correlation ---------------------------------------------- #

    def record_submit_started(self, job_id: str, at: str | None = None) -> dict[str, Any]:
        """Persist `submit_started_at` and count the facade dispatch attempt.

        Called when the dispatcher begins sending the HTTP request upstream.
        The first timestamp wins: a repeated call does not rewrite history.
        """
        moment = at or utc_now_iso()
        self._require_text(moment, "at")

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            self._require_job(connection, job_id)
            connection.execute(
                "UPDATE jobs SET submit_started_at=COALESCE(submit_started_at, ?),"
                " dispatch_attempts=dispatch_attempts+1, updated_at=? WHERE id=?",
                (moment, utc_now_iso(), job_id),
            )
            return self._job_row(connection, job_id)

        return self._write(work)

    def record_submit_ack(
        self, job_id: str, upstream_request_id: str, at: str | None = None
    ) -> dict[str, Any]:
        """Pin the upstream request id and ack time for ``job_id``.

        Immutability (PRD sections 3 and 7): writing the same value again is
        allowed and changes nothing. Writing a *different* value - or pinning
        the same upstream request id to another job - raises
        :class:`UpstreamRequestIdConflictError` and leaves the stored rows
        untouched. The upstream request id is never cleared.
        """
        self._require_text(upstream_request_id, "upstream_request_id")
        moment = at or utc_now_iso()

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            row = self._require_job(connection, job_id)
            existing = row["upstream_request_id"]
            if existing is not None and existing != upstream_request_id:
                raise UpstreamRequestIdConflictError(
                    f"job {job_id} already has upstream request id {existing!r}"
                )
            owner = connection.execute(
                "SELECT id FROM jobs WHERE upstream_request_id=? AND id<>?",
                (upstream_request_id, job_id),
            ).fetchone()
            if owner is not None:
                raise UpstreamRequestIdConflictError(
                    f"upstream request id is already pinned to another job"
                )
            if existing is None:
                try:
                    connection.execute(
                        "UPDATE jobs SET upstream_request_id=?,"
                        " submit_acknowledged_at=COALESCE(submit_acknowledged_at, ?),"
                        " updated_at=? WHERE id=?",
                        (upstream_request_id, moment, utc_now_iso(), job_id),
                    )
                except sqlite3.IntegrityError as exc:
                    raise UpstreamRequestIdConflictError(
                        "upstream request id is already pinned to another job"
                    ) from exc
            return self._job_row(connection, job_id)

        return self._write(work)

    def set_upstream_phase(self, job_id: str, phase: str | None) -> dict[str, Any]:
        """Set the *internal* upstream phase (e.g. ``reconciling``).

        This is internal reconciliation bookkeeping; it is never a public job
        status and never introduces a new facade state.
        """

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            self._require_job(connection, job_id)
            connection.execute(
                "UPDATE jobs SET upstream_phase=?, updated_at=? WHERE id=?",
                (phase, utc_now_iso(), job_id),
            )
            return self._job_row(connection, job_id)

        return self._write(work)

    def set_reconcile_after(self, job_id: str, ts: float | None) -> dict[str, Any]:
        """Set the epoch-seconds reconciliation deadline, or clear it.

        ``None`` clears the deadline, which is what a job leaving the
        reconciliation set needs: returning a job to the submit path (WP5) must
        stop the reconciler from re-selecting it, and a terminal job must not
        carry a deadline it can never honour. The signature has always declared
        ``float | None`` and the body has always written ``NULL`` for ``None``;
        the validation below now matches both.
        """

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            self._require_job(connection, job_id)
            connection.execute(
                "UPDATE jobs SET reconcile_after=?, updated_at=? WHERE id=?",
                (None if ts is None else self._require_epoch(ts, "reconcile_after"), utc_now_iso(), job_id),
            )
            return self._job_row(connection, job_id)

        return self._write(work)

    def touch_last_observed(self, job_id: str, ts: float | None = None) -> dict[str, Any]:
        """Record when upstream state was last observed (epoch seconds)."""
        self._require_epoch(ts, "last_observed_at")
        moment = utc_now().timestamp() if ts is None else float(ts)

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            self._require_job(connection, job_id)
            connection.execute(
                "UPDATE jobs SET last_observed_at=?, updated_at=? WHERE id=?",
                (moment, utc_now_iso(), job_id),
            )
            return self._job_row(connection, job_id)

        return self._write(work)

    def increment_dispatch_attempts(self, job_id: str) -> dict[str, Any]:
        """Increment the *facade* dispatch/recovery counter."""

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            self._require_job(connection, job_id)
            connection.execute(
                "UPDATE jobs SET dispatch_attempts=dispatch_attempts+1, updated_at=? WHERE id=?",
                (utc_now_iso(), job_id),
            )
            return self._job_row(connection, job_id)

        return self._write(work)

    # -- status, result, cancel -------------------------------------------- #

    def set_status(
        self,
        job_id: str,
        new_status: str,
        *,
        progress: float | None = None,
        error_json: str | None = None,
        upstream_status_json: str | None = None,
        expected_status: str | None = None,
        retire_outbox: bool = True,
    ) -> dict[str, Any]:
        """Apply a state-machine-checked status change.

        ``contracts.validate_transition`` is the single authority: an illegal
        transition raises :class:`InvalidTransitionError` and **nothing** is
        written. Terminal states have no outgoing edges, so `completed`,
        `failed` and `cancelled` are irreversible - including against a late
        upstream result (the PRD requires late results to be discarded rather
        than overwrite `cancelled`). Keyword arguments carrying upstream data
        are only meaningful for a transition that actually happens.

        ``retire_outbox`` defaults to ``True`` and preserves the legacy facade
        rule "a Job status change supersedes that Job's pending dispatch work"
        exactly as it was: every non-terminal write also marks the Job's
        ``pending``/``processing`` outbox rows ``done``. J3's command publisher
        passes ``retire_outbox=False`` for its ``queued -> submitting`` write,
        because in the new plane that same row **is** the publish intent the
        transition is about - retiring it there would silently discard the
        command the publisher was about to publish. The retirement of a
        **terminal** write is not suppressible: "a terminal Job has no pending
        dispatch work" is an invariant, not a caller preference.
        """
        if new_status not in FACADE_STATES:
            raise InvalidInputError(f"unknown facade status: {new_status!r}")
        if progress is not None and not isinstance(progress, (int, float)):
            raise InvalidInputError("progress must be a number")

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            row = self._require_job(connection, job_id)
            current = row["status"]
            if expected_status is not None and current != expected_status:
                # Cooperative concurrency check for the dispatcher: another
                # writer already moved the job, so this is not an illegal
                # transition, it is a lost race.
                raise InvalidTransitionError(
                    f"job {job_id} is {current!r}, expected {expected_status!r}"
                )
            try:
                validate_transition(current, new_status)
            except ValueError as exc:
                raise InvalidTransitionError(str(exc)) from exc

            sets = ["status=?", "updated_at=?"]
            values: list[Any] = [new_status, utc_now_iso()]
            if progress is not None:
                sets.append("progress=?")
                values.append(float(progress))
            if error_json is not None:
                sets.append("error_json=?")
                values.append(error_json)
            if upstream_status_json is not None:
                sets.append("upstream_status_json=?")
                values.append(upstream_status_json)
            if new_status == "processing" and row["started_at"] is None:
                sets.append("started_at=?")
                values.append(utc_now_iso())
            if new_status == "completed":
                # J2-R1-01: a Job with an execution command may only reach
                # `completed` through the result commit, which writes the
                # committed artifact and the result columns in one transaction.
                # This generic path would otherwise produce "completed but no
                # artifact"; refuse it before anything is written (so the
                # command is not settled either). Legacy Jobs are unaffected.
                _require_committed_artifact_for_completed(connection, job_id)
                sets.append("completed_at=?")
                values.append(utc_now_iso())
            if new_status == "cancelled":
                sets.append("cancelled_at=?")
                values.append(utc_now_iso())
            if new_status in TERMINAL_STATES:
                # A terminal job has no pending dispatch work.
                sets.append("reconcile_after=NULL")

            values.append(job_id)
            connection.execute(f"UPDATE jobs SET {', '.join(sets)} WHERE id=?", values)
            if retire_outbox or new_status in TERMINAL_STATES:
                connection.execute(
                    "UPDATE outbox SET status=?, sent_at=COALESCE(sent_at, ?), last_error=NULL"
                    " WHERE job_id=? AND status IN (?, ?)",
                    (OUTBOX_DONE, utc_now_iso(), job_id, OUTBOX_PENDING, OUTBOX_PROCESSING),
                )
            if new_status in TERMINAL_STATES:
                # Same transaction as the Job terminal write (see the helper).
                _settle_command_for_terminal_write(
                    connection,
                    job_id,
                    new_status,
                    attempt_state="superseded" if new_status == "cancelled" else None,
                )
            return self._job_row(connection, job_id)

        return self._write(work)

    def record_result(
        self,
        job_id: str,
        locator_json: str,
        sha256: str,
        result_schema_version: str = "2",
    ) -> dict[str, Any]:
        """Persist the durable result locator, its hash and schema version.

        The locator is a facade-owned pointer (relative artifact/API location);
        it never carries a pre-signed URL or a secret.
        """
        self._require_text(locator_json, "locator_json")
        self._require_text(sha256, "sha256")
        self._require_text(result_schema_version, "result_schema_version")

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            row = self._require_job(connection, job_id)
            if row["status"] in TERMINAL_STATES and row["status"] != "completed":
                # A late result must never overwrite a cancelled/failed job.
                raise InvalidTransitionError(
                    f"job {job_id} is {row['status']!r}; refusing to store a late result"
                )
            connection.execute(
                "UPDATE jobs SET result_locator_json=?, result_sha256=?,"
                " result_schema_version=?, updated_at=? WHERE id=?",
                (locator_json, sha256, result_schema_version, utc_now_iso(), job_id),
            )
            return self._job_row(connection, job_id)

        return self._write(work)

    def get_result_locator(self, job_id: str) -> dict[str, Any] | None:
        """Return ``{locator_json, sha256, result_schema_version}`` or ``None``.

        Locked like every other read: a locator written by an uncommitted
        transaction is not observable.
        """

        def work(connection: sqlite3.Connection) -> dict[str, Any] | None:
            row = connection.execute(
                "SELECT result_locator_json, result_sha256, result_schema_version"
                " FROM jobs WHERE id=?",
                (job_id,),
            ).fetchone()
            if row is None or row["result_locator_json"] is None:
                return None
            return {
                "locator_json": row["result_locator_json"],
                "sha256": row["result_sha256"],
                "result_schema_version": row["result_schema_version"],
            }

        return self._read(work)

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        """Cancel a job according to the state machine and write `cancelled_at`.

        Idempotent: cancelling an already cancelled job returns the stored row
        unchanged (and keeps the original `cancelled_at`). A terminal
        `completed`/`failed` job is never rewritten - the current row is
        returned as-is instead of raising, so a cancel race cannot corrupt a
        terminal state.
        """
        if not isinstance(job_id, str) or not job_id:
            raise JobNotFoundError("job not found")

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            row = self._require_job(connection, job_id)
            if row["status"] == "cancelled":
                return dict(row)
            if row["status"] in TERMINAL_STATES:
                return dict(row)
            connection.execute(
                "UPDATE jobs SET status='cancelled', cancelled_at=?, reconcile_after=NULL,"
                " updated_at=? WHERE id=?",
                (utc_now_iso(), utc_now_iso(), job_id),
            )
            connection.execute(
                "UPDATE outbox SET status=?, sent_at=COALESCE(sent_at, ?), last_error=NULL"
                " WHERE job_id=? AND status IN (?, ?)",
                (OUTBOX_DONE, utc_now_iso(), job_id, OUTBOX_PENDING, OUTBOX_PROCESSING),
            )
            # Cancel settles the command in the same transaction, and an active
            # attempt of that command is superseded: the terminal-write invariant
            # holds for the cancel path exactly as it does for `set_status`.
            _settle_command_for_terminal_write(
                connection, job_id, "cancelled", attempt_state="superseded"
            )
            return self._job_row(connection, job_id)

        return self._write(work)

    # -- outbox ------------------------------------------------------------ #

    def claim_due_outbox(
        self,
        now: float | None = None,
        limit: int = 10,
        kind: str | None = None,
    ) -> list[dict[str, Any]]:
        """Atomically claim up to ``limit`` due pending outbox items.

        Selects ``status='pending' AND (next_attempt_at IS NULL OR
        next_attempt_at <= now)`` ordered by ``(next_attempt_at, created_at,
        id)`` and flips the claimed rows to ``processing`` in the *same*
        transaction, so two concurrent callers can never claim the same item.

        ``kind`` is an optional **exclusive** filter added by J3 for the single
        publisher constraint (H1): the legacy facade dispatcher claims every
        kind (``kind=None``, the default - its behaviour is unchanged), while the
        JetStream command publisher passes ``kind='command'`` so it can never
        claim - and therefore never retire - a legacy ``kind='submit'`` row, and
        vice versa. Filtering inside the claim transaction (rather than after
        it) is what makes "a publisher only ever touches its own kind" true
        instead of merely intended: a claimed row is ``processing`` and would
        otherwise be stranded by a caller that decided to skip it.
        """
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise InvalidInputError("limit must be a positive integer")
        if kind is not None:
            self._require_text(kind, "kind")
        moment = utc_now().timestamp() if now is None else self._require_epoch(now, "now")

        def work(connection: sqlite3.Connection) -> list[dict[str, Any]]:
            query = (
                "SELECT * FROM outbox WHERE status=? AND (next_attempt_at IS NULL OR"
                " next_attempt_at <= ?)"
            )
            args: list[Any] = [OUTBOX_PENDING, moment]
            if kind is not None:
                query += " AND kind=?"
                args.append(kind)
            query += " ORDER BY next_attempt_at, created_at, id LIMIT ?"
            args.append(limit)
            rows = connection.execute(query, args).fetchall()
            claimed: list[dict[str, Any]] = []
            for row in rows:
                cursor = connection.execute(
                    "UPDATE outbox SET status=? WHERE id=? AND status=?",
                    (OUTBOX_PROCESSING, row["id"], OUTBOX_PENDING),
                )
                if cursor.rowcount == 1:
                    item = dict(row)
                    item["status"] = OUTBOX_PROCESSING
                    claimed.append(item)
            return claimed

        return self._write(work)

    def complete_outbox(self, outbox_id: str) -> dict[str, Any]:
        """Mark an outbox item done and stamp ``sent_at``."""

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            row = self._require_outbox(connection, outbox_id)
            connection.execute(
                "UPDATE outbox SET status=?, sent_at=COALESCE(sent_at, ?), last_error=NULL"
                " WHERE id=?",
                (OUTBOX_DONE, utc_now_iso(), outbox_id),
            )
            updated = self._outbox_row(connection, outbox_id)
            return updated if updated is not None else row

        return self._write(work)

    def fail_outbox(
        self,
        outbox_id: str,
        last_error: str,
        next_attempt_at: float | None = None,
    ) -> dict[str, Any]:
        """Record a failed dispatch attempt and schedule the next one.

        ``next_attempt_at is None`` marks the item terminally failed (no further
        pickup); a timestamp keeps it retryable as ``pending``. Job/upstream
        correlation columns are untouched: retry bookkeeping never clears
        submit uncertainty.
        """
        self._require_text(last_error, "last_error")
        if next_attempt_at is not None:
            self._require_epoch(next_attempt_at, "next_attempt_at")

        def work(connection: sqlite3.Connection) -> dict[str, Any]:
            self._require_outbox(connection, outbox_id)
            status = OUTBOX_FAILED if next_attempt_at is None else OUTBOX_PENDING
            connection.execute(
                "UPDATE outbox SET status=?, attempts=attempts+1, last_error=?,"
                " next_attempt_at=? WHERE id=?",
                (
                    status,
                    last_error,
                    None if next_attempt_at is None else float(next_attempt_at),
                    outbox_id,
                ),
            )
            updated = self._outbox_row(connection, outbox_id)
            return updated if updated is not None else {}

        return self._write(work)

    def recover_processing_outbox(
        self,
        stale_before: float,
        *,
        now: float | None = None,
        job_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Process-start recovery: re-queue ``processing`` items left behind.

        A ``processing`` row means the single dispatcher had claimed the command
        when the process died (or is still working on it). At startup, items
        whose ``created_at`` is older than ``stale_before`` (epoch seconds) go
        back to ``pending`` so the command is retried at most once more. This is
        *recovery of an in-process claim*, not a worker lease: no owner is
        recorded, nothing is fenced, and the row is not deleted.

        The recovery changes only the two scheduling columns; every
        submit-uncertainty field (``jobs.upstream_request_id``,
        ``submit_started_at``, ``submit_acknowledged_at``, ``upstream_phase``,
        ``reconcile_after``, ``last_observed_at``, ``dispatch_attempts`` and the
        outbox ``payload_json``/``last_error``/``attempts``) is preserved
        verbatim, so a retry cannot silently re-submit as if nothing had been
        sent.
        """
        threshold = self._require_epoch(stale_before, "stale_before")
        moment = utc_now().timestamp() if now is None else self._require_epoch(now, "now")

        def work(connection: sqlite3.Connection) -> list[dict[str, Any]]:
            query = (
                "SELECT * FROM outbox WHERE status=? AND created_at <= ?"
            )
            args: list[Any] = [OUTBOX_PROCESSING, to_iso(datetime.fromtimestamp(threshold, timezone.utc))]
            if job_id is not None:
                query += " AND job_id=?"
                args.append(job_id)
            query += " ORDER BY created_at, id"
            rows = connection.execute(query, args).fetchall()
            recovered: list[dict[str, Any]] = []
            for row in rows:
                connection.execute(
                    "UPDATE outbox SET status=?, next_attempt_at=? WHERE id=? AND status=?",
                    (OUTBOX_PENDING, moment, row["id"], OUTBOX_PROCESSING),
                )
                updated = self._outbox_row(connection, row["id"])
                if updated is not None:
                    recovered.append(updated)
            return recovered

        return self._write(work)

    def get_outbox(self, outbox_id: str) -> dict[str, Any] | None:
        """Return one outbox row, or ``None`` (read under the store lock)."""
        return self._read(lambda connection: Database._outbox_row(connection, outbox_id))

    def list_outbox(self, job_id: str | None = None) -> list[dict[str, Any]]:
        """Return outbox rows, optionally filtered by job (test/diagnostic use).

        Locked like every other read, so a claimed-but-uncommitted item is never
        handed to a diagnostic caller.
        """

        def work(connection: sqlite3.Connection) -> list[dict[str, Any]]:
            if job_id is None:
                rows = connection.execute(
                    "SELECT * FROM outbox ORDER BY created_at, id"
                ).fetchall()
            else:
                rows = connection.execute(
                    "SELECT * FROM outbox WHERE job_id=? ORDER BY created_at, id", (job_id,)
                ).fetchall()
            return [dict(row) for row in rows]

        return self._read(work)

    def count_outbox(
        self, *, status: str | None = None, kind: str | None = None
    ) -> int:
        """Count outbox rows, optionally filtered by ``status`` and/or ``kind``.

        Added by J3 for the bounded-backlog observation PRD section 8 requires
        ("配置明确 ... outbox 上限"): the command publisher reads
        ``count_outbox(status='pending', kind='command')`` to report how far the
        publish backlog is from ``STT_HUB_OUTBOX_MAX_PENDING``. It is a pure
        read - it never retires, claims or rewrites a row - and it deliberately
        cannot be used to *drain* anything, so it cannot become a second
        scheduling path.
        """
        if status is not None:
            self._require_text(status, "status")
            if status not in OUTBOX_STATUSES:
                raise InvalidInputError(f"unknown outbox status: {status!r}")
        if kind is not None:
            self._require_text(kind, "kind")

        def work(connection: sqlite3.Connection) -> int:
            query = "SELECT COUNT(*) AS n FROM outbox WHERE 1=1"
            args: list[Any] = []
            if status is not None:
                query += " AND status=?"
                args.append(status)
            if kind is not None:
                query += " AND kind=?"
                args.append(kind)
            row = connection.execute(query, args).fetchone()
            return int(row["n"]) if row is not None else 0

        return self._read(work)

    # -- internals --------------------------------------------------------- #

    @staticmethod
    def _is_idempotency_conflict(exc: sqlite3.IntegrityError) -> bool:
        """True only for a collision on the partial unique `jobs_idem` index.

        The check also inspects the chained cause: :meth:`create_job` may
        classify an error it wrapped itself, and only the index name proves the
        conflict came from `(client_id, idempotency_key)`.
        """
        messages = []
        current: BaseException | None = exc
        while current is not None and len(messages) < 4:
            messages.append(str(current))
            current = current.__cause__
        joined = " ".join(messages)
        return "jobs_idem" in joined or (
            "jobs.client_id, jobs.idempotency_key" in joined
            and "UNIQUE constraint failed" in joined
        )

    @staticmethod
    def _idempotent_match(
        connection: sqlite3.Connection,
        client_id: str,
        idempotency_key: str | None,
        request_fingerprint: str | None,
    ) -> dict[str, Any] | None:
        """Return the canonical job for this idempotent request, if any.

        Same key + same fingerprint replays the stored job (no new row). Same
        key + different fingerprint raises
        :class:`IdempotencyConflictError` - the old job is not returned and no
        new row is written.
        """
        if idempotency_key is None:
            return None
        row = connection.execute(
            "SELECT * FROM jobs WHERE client_id=? AND idempotency_key=?",
            (client_id, idempotency_key),
        ).fetchone()
        if row is None:
            return None
        if row["request_fingerprint"] != request_fingerprint:
            raise IdempotencyConflictError(
                "Idempotency-Key was reused with a different request fingerprint"
            )
        return dict(row)

    @staticmethod
    def _job_row(connection: sqlite3.Connection, job_id: str) -> dict[str, Any]:
        row = connection.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:  # pragma: no cover - defensive
            raise JobNotFoundError(f"job {job_id!r} not found")
        return dict(row)

    @staticmethod
    def _job_row_or_none(connection: sqlite3.Connection, job_id: str) -> dict[str, Any] | None:
        """Lock-free job lookup used by the locked read methods."""
        row = connection.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return dict(row) if row is not None else None

    @staticmethod
    def _require_job(connection: sqlite3.Connection, job_id: str) -> sqlite3.Row:
        if not isinstance(job_id, str) or not job_id:
            raise JobNotFoundError("job not found")
        row = connection.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise JobNotFoundError(f"job {job_id!r} not found")
        return row

    @staticmethod
    def _outbox_row(connection: sqlite3.Connection, outbox_id: str) -> dict[str, Any] | None:
        row = connection.execute("SELECT * FROM outbox WHERE id=?", (outbox_id,)).fetchone()
        return dict(row) if row is not None else None

    @staticmethod
    def _require_outbox(connection: sqlite3.Connection, outbox_id: str) -> dict[str, Any]:
        row = Database._outbox_row(connection, outbox_id)
        if row is None:
            raise JobNotFoundError(f"outbox item {outbox_id!r} not found")
        return row

    @staticmethod
    def _require_text(value: Any, field: str) -> str:
        if not isinstance(value, str) or not value:
            raise InvalidInputError(f"{field} must be a non-empty string")
        return value

    @staticmethod
    def _require_epoch(value: Any, field: str) -> float:
        if value is None:
            raise InvalidInputError(f"{field} must be epoch seconds")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise InvalidInputError(f"{field} must be a number of epoch seconds")
        return float(value)


# --------------------------------------------------------------------------- #
# Convenience helpers used by later work packages
# --------------------------------------------------------------------------- #


def dumps(value: Any) -> str:
    """Canonical JSON for payload/metadata/locator columns."""
    return canonical_json(value)


def loads(value: str | None, default: Any = None) -> Any:  # pragma: no cover - trivial
    """Parse a JSON column, returning ``default`` when empty or absent."""
    if not value:
        return default
    return json.loads(value)


def iter_rows(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:  # pragma: no cover
    """Materialize sqlite rows for callers that need plain dicts."""
    return [dict(row) for row in rows]
