"""Execution-plane durable store (J2): command, attempt, result artifact.

Scope (``docs/program/schema-design.md`` sections 3-5, ``protocol-v1.md``
sections 2/4/5/8/9, C02/C03/C04/C05):

* **One canonical command per Job.** :func:`accept_command` writes the Job, its
  ``execution_commands`` row and its ``outbox(kind='command')`` publish intent in
  ONE ``BEGIN IMMEDIATE`` transaction. ``execution_commands_job`` and
  ``outbox_command`` are the database-level guarantees behind "one logical
  execution command per Job" (C02/B04).
* **begin is the only place an attempt is created** (:func:`begin_attempt`):
  idempotent by ``(worker_id, incarnation, start_request_id)``, at most one
  ``active`` attempt per command (partial unique index), supersede in one
  transaction when a different delivery / different incarnation arrives, and a
  skip predicate that creates nothing once the Job or the command is terminal.
* **Attempt currentness gates result writes** (:func:`submit_result`,
  :func:`fail_attempt`, :func:`report_progress`). A superseded/done/failed
  attempt can no longer write canonical state, and a terminal Job refuses every
  late write. This is a *result write permission* check only: it is not GPU
  fencing, not a lease, and there is no clock input anywhere in this module
  (no ``*_expires_at`` column exists to read).
* **Result commit order is fixed** (protocol-v1 section 8): the artifact bytes
  are written to a temp file, ``fsync``-ed and atomically renamed BEFORE a short
  database transaction records the locator/hash/schema version, marks the
  command ``satisfied``, the attempt ``done`` and the Job ``completed``. There
  is therefore no durable state in which a Job is ``completed`` without a
  committed artifact row and a file whose ``sha256`` matches.

Deliberately absent (``schema-design.md`` section 1.2, ADR-0002): no lease or
expiry, no takeover-by-timeout, no second/retry/delay queue, no DLQ, no
scheduler and no background scanner. Nothing in this module creates an attempt
on a timer; a new attempt only ever answers an authenticated ``begin``.

Wired to production by the J5 atomic cutover: :func:`accept_command` is what
every public create path calls, writing the Job, its command and its
``kind='command'`` publish intent in one transaction. The legacy ``submit`` kind
is no longer produced (only historical rows remain, never consumed).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from stt_hub.contracts import (
    SOURCE_TYPES,
    TERMINAL_STATES,
    canonical_json,
    validate_canonical_result,
)
from stt_hub.result_normalizer import render_srt, render_txt
from stt_hub.server import db as store

__all__ = [
    "COMMAND_STATES",
    "COMMAND_TERMINAL_STATES",
    "ATTEMPT_STATES",
    "ATTEMPT_TERMINAL_STATES",
    "ARTIFACT_STATES",
    "COMMAND_SCHEMA",
    "JOB_STATUS_FOR_COMMAND_STATE",
    "COMMAND_STATE_FOR_JOB_STATUS",
    "PROTOCOL_VERSION",
    "RESULT_SCHEMA_VERSION",
    "REQUIRED_CAPABILITIES",
    "WORKER_PHASES",
    "STAGE_STATES",
    "MAX_INLINE_RESULT_BYTES",
    "CommandStateError",
    "AttemptStateError",
    "AttemptIdentityReusedError",
    "ResultOutcome",
    "BeginResult",
    "PublishAckResult",
    "ResultFileStore",
    "new_command_id",
    "new_attempt_id",
    "new_artifact_id",
    "accept_command",
    "begin_attempt",
    "is_current_attempt",
    "attempt_authorization",
    "report_progress",
    "submit_result",
    "complete_uploaded_result",
    "stage_result_upload",
    "result_locator_json",
    "fail_attempt",
    "settle_exhausted",
    "record_publish_ack",
    "settle_command_for_job_terminal",
    "get_command",
    "get_command_for_job",
    "get_attempt",
    "list_attempts",
    "get_artifact",
    "list_artifacts",
    "read_command",
    "read_command_for_job",
    "read_attempt",
    "read_attempt_history",
    "read_committed_artifact",
    "command_payload_json",
    "record_worker_observation",
    "get_worker_observation",
    "require_committed_artifact_for_completion",
    "require_canonical_result",
    "read_job_progress",
    "read_job_progress_map",
    "job_progress_plane",
    "is_new_execution_plane",
    "MAX_RESULT_ARTIFACT_BYTES",
]

# --------------------------------------------------------------------------- #
# Vocabulary (mirrors the CHECK domains declared by 003/004)
# --------------------------------------------------------------------------- #

#: ``execution_commands.state`` domain (003 CHECK).
COMMAND_STATES = frozenset(
    {"pending", "sent", "satisfied", "failed", "cancelled", "exhausted"}
)

#: The terminal command set (protocol-v1 section 2). Membership is what makes
#: ``begin`` skip, so it is deliberately explicit rather than "not pending/sent".
COMMAND_TERMINAL_STATES = frozenset({"satisfied", "failed", "cancelled", "exhausted"})

#: ``attempts.state`` domain (003 CHECK). ``exhausted`` is a *command* state and
#: must never appear here.
ATTEMPT_STATES = frozenset({"active", "superseded", "done", "failed"})
ATTEMPT_TERMINAL_STATES = frozenset({"superseded", "done", "failed"})

#: ``result_artifacts.state`` domain (004 CHECK).
ARTIFACT_STATES = frozenset({"staged", "committed", "orphan"})

#: ``worker_observations.phase`` domain (004 CHECK).
WORKER_PHASES = frozenset({"loading", "idle", "working", "error"})

#: Upload lifecycle used by :class:`ResultFileStore` (not a database domain).
STAGE_STATES = frozenset({"staged", "committed", "abandoned"})

COMMAND_SCHEMA = "stt.command"
PROTOCOL_VERSION = "1"
RESULT_SCHEMA_VERSION = "2"
RESULT_SCHEMA_NAME = "stt.result"

#: Capability vocabulary of command v1. An unknown capability is a caller bug
#: (``capability_unsupported`` at the protocol level), never silently dropped.
REQUIRED_CAPABILITIES = frozenset({"word_timestamps", "diarization"})

#: Inline result ceiling (protocol-v1 section 3).
MAX_INLINE_RESULT_BYTES = 1048576

#: Hard ceiling for a streamed ``result-artifact`` upload. The internal route
#: enforces the configured budget first; this constant is the module-level
#: ceiling the store itself will not write past, so a misconfigured deployment
#: cannot turn the artifact upload into an unbounded write. It only bounds
#: *bytes*: a result larger than this must be split by the caller, not silently
#: truncated.
MAX_RESULT_ARTIFACT_BYTES = 8388608

#: The Job status each terminal command state settles to (schema-design §4.1).
#: Kept as one table so the command and Job vocabularies cannot drift apart.
JOB_STATUS_FOR_COMMAND_STATE = {
    "satisfied": "completed",
    "failed": "failed",
    "cancelled": "cancelled",
    "exhausted": "failed",
}

#: And the inverse, used by the terminal-write settlement.
COMMAND_STATE_FOR_JOB_STATUS = {
    "completed": "satisfied",
    "failed": "failed",
    "cancelled": "cancelled",
}

_ID_RE = re.compile(r"^[a-z]{2,6}_[0-9a-f]{32}$")
_LOCATOR_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #


class CommandStateError(store.StoreError):
    """The command is not in a state that permits the requested write."""


class AttemptStateError(store.StoreError):
    """The attempt is not current (or is not writable) for the requested write."""


class CompletedWithoutArtifactError(store.StoreError):
    """A new-plane Job was about to become ``completed`` without an artifact.

    Raised on the generic terminal write path (J2-R1-01). A Job with an
    ``execution_commands`` row may only reach ``completed`` through
    :func:`submit_result`, which writes the committed artifact and the Job's
    result columns in the same transaction.
    """


class ResultTooLargeError(store.InvalidInputError):
    """A result payload exceeded its byte budget.

    A distinct subclass so the wire layer can answer 413 for "too large" while a
    shape/schema refusal stays 400 ``invalid_payload`` (J4-R1-01): both are
    ``InvalidInputError`` to the store, but they are different protocol answers.
    """


class AttemptIdentityReusedError(store.InvalidInputError):
    """A ``start_request_id`` was reused for a different command/Job.

    protocol-v1 section 4 rule 2: a replay of the same begin must be for the
    same command, so a mismatch is ``400 invalid_payload``
    (``start_request_id_reused_for_other_command``) and never a handed-over
    attempt.
    """


# --------------------------------------------------------------------------- #
# ID helpers (shape is frozen by protocol-v1 section 0)
# --------------------------------------------------------------------------- #


def new_command_id() -> str:
    """``cmd_`` + 32 lowercase hex."""
    return "cmd_" + uuid.uuid4().hex


def new_attempt_id() -> str:
    """``att_`` + 32 lowercase hex."""
    return "att_" + uuid.uuid4().hex


def new_artifact_id() -> str:
    """``art_`` + 32 lowercase hex."""
    return "art_" + uuid.uuid4().hex


def _new_start_request_id() -> str:
    """Worker-scoped begin idempotency key (test/helper convenience only)."""
    return "sr_" + uuid.uuid4().hex


# --------------------------------------------------------------------------- #
# Validation helpers
# --------------------------------------------------------------------------- #


def _require_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise store.InvalidInputError(f"{field} must be a non-empty string")
    return value


def _require_capabilities(value: Iterable[str] | None) -> list[str]:
    items: list[str] = []
    if value is None:
        return items
    if isinstance(value, (str, bytes)):
        raise store.InvalidInputError("required_capabilities must be a sequence of names")
    for item in value:
        if not isinstance(item, str) or item not in REQUIRED_CAPABILITIES:
            raise store.InvalidInputError(f"unknown capability: {item!r}")
        if item not in items:
            items.append(item)
    return items


def _require_sha256(value: Any) -> str:
    if not isinstance(value, str) or not _HEX64_RE.match(value):
        raise store.InvalidInputError("sha256 must be 64 lowercase hex characters")
    return value


def _require_delivery_facts(delivery_count: Any, redelivered: Any) -> tuple[int, int]:
    """``broker.delivery_count``/``redelivered`` are mandatory begin inputs.

    protocol-v1 section 4: a missing fact must NOT be read as "same delivery".
    """
    if isinstance(delivery_count, bool) or not isinstance(delivery_count, int) or delivery_count < 1:
        raise store.InvalidInputError("broker.delivery_count must be a positive integer")
    if not isinstance(redelivered, bool):
        raise store.InvalidInputError("broker.redelivered must be a boolean")
    return delivery_count, 1 if redelivered else 0


def _require_canonical_result_bytes(data: bytes) -> None:
    """The ONE canonical-result gate, shared by every result submission path.

    J4-R1-01: protocol-v1 section 8 step 1 and C04 require the Server to validate
    a result's schema (and, separately, its size/hash) *before* accepting it -
    whichever path delivered the bytes. The inline path validated in the HTTP
    layer while the ``result-artifact`` path did not, so a Worker could commit a
    non-canonical (even non-JSON) payload as the canonical result.

    Validation therefore lives here, below both paths: UTF-8, JSON, then
    :func:`require_canonical_result` (the frozen wire shape plus the canonical
    contract). Anything else is ``InvalidInputError``, which the internal API
    maps to its ``invalid_payload`` refusal with no canonical state written.
    """
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise store.InvalidInputError("result payload is not UTF-8 JSON") from exc
    try:
        document = json.loads(text)
    except ValueError as exc:
        raise store.InvalidInputError("result payload is not valid JSON") from exc
    require_canonical_result(document)


#: Closed key sets of the canonical **v2** wire shape. The canonical contract
#: (``contracts.validate_canonical_result``) deliberately *drops* unknown keys -
#: that is the public normalization rule and stays unchanged - so the stricter
#: "no unknown key" wire rule is enforced here and shared by every result
#: submission path (J4-R1-01).
RESULT_WIRE_KEYS = frozenset(
    {
        "text",
        "language",
        "segments",
        "alignment_precision",
        "backend",
        "model",
        "schema_version",
    }
)
REQUIRED_RESULT_WIRE_KEYS = RESULT_WIRE_KEYS
SEGMENT_WIRE_KEYS = frozenset({"text", "start", "end", "speaker", "words"})
REQUIRED_SEGMENT_WIRE_KEYS = frozenset({"text", "speaker"})
WORD_WIRE_KEYS = frozenset({"text", "start", "end", "speaker"})
REQUIRED_WORD_WIRE_KEYS = frozenset({"text", "start", "end"})


def require_canonical_result(document: Any) -> dict[str, Any]:
    """Validate the result wire shape and return the normalized canonical dict.

    The single gate behind both the inline and the ``result-artifact`` paths, and
    the one the internal API's request validator delegates to. Raises
    ``InvalidInputError`` (never a bare ``ValueError``) so every caller maps it to
    the same refusal.
    """
    if not isinstance(document, Mapping):
        raise store.InvalidInputError("result payload must be a JSON object")
    keys = set(document)
    if not REQUIRED_RESULT_WIRE_KEYS <= keys or not keys <= RESULT_WIRE_KEYS:
        raise store.InvalidInputError("result payload has unknown or missing keys")
    segments = document.get("segments")
    if not isinstance(segments, list):
        raise store.InvalidInputError("result.segments must be an array")
    for segment in segments:
        if not isinstance(segment, Mapping):
            raise store.InvalidInputError("result segment must be an object")
        segment_keys = set(segment)
        if (
            not REQUIRED_SEGMENT_WIRE_KEYS <= segment_keys
            or not segment_keys <= SEGMENT_WIRE_KEYS
        ):
            raise store.InvalidInputError("result segment has unknown or missing keys")
        words = segment.get("words", [])
        if not isinstance(words, list):
            raise store.InvalidInputError("result segment words must be an array")
        for word in words:
            if not isinstance(word, Mapping):
                raise store.InvalidInputError("result word must be an object")
            word_keys = set(word)
            if (
                not REQUIRED_WORD_WIRE_KEYS <= word_keys
                or not word_keys <= WORD_WIRE_KEYS
            ):
                raise store.InvalidInputError("result word has unknown or missing keys")
    try:
        return validate_canonical_result(dict(document))
    except ValueError as exc:
        raise store.InvalidInputError("result payload is not a canonical result") from exc


def command_payload_json(
    *,
    command_id: str,
    job_id: str,
    source_type: str,
    required_capabilities: Sequence[str] = (),
    model: str | None = None,
    language: str | None = None,
) -> str:
    """The immutable ``stt.command`` v1 publish payload.

    Routing metadata only. The list below is the message-level form of the
    protocol-v1 section 2 prohibition: no audio/video bytes, no transcript text,
    no private file path, no presigned URL, no token or credential ever appears
    in this document.
    """
    if not _ID_RE.match(command_id or "") or not command_id.startswith("cmd_"):
        raise store.InvalidInputError(f"bad command id: {command_id!r}")
    if not _ID_RE.match(job_id or "") or not job_id.startswith("tr_"):
        raise store.InvalidInputError(f"bad job id: {job_id!r}")
    if source_type not in SOURCE_TYPES:
        raise store.InvalidInputError(f"unknown source_type: {source_type!r}")
    body: dict[str, Any] = {
        "schema": COMMAND_SCHEMA,
        "protocol_version": PROTOCOL_VERSION,
        "command_id": command_id,
        "job_id": job_id,
        "source_type": source_type,
        "required_capabilities": list(required_capabilities),
    }
    if model is not None:
        body["model"] = model
    if language is not None:
        body["language"] = language
    return canonical_json(body)


def _row(connection: sqlite3.Connection, query: str, args: Sequence[Any]) -> dict[str, Any] | None:
    found = connection.execute(query, args).fetchone()
    return dict(found) if found is not None else None


# --------------------------------------------------------------------------- #
# Result: (outcome, payload)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class ResultOutcome:
    """Outcome of a result write (protocol-v1 sections 5/6/8).

    ``kind`` is the exact wording the internal surface maps to a response:

    * ``accepted``       - the write committed (200);
    * ``already_accepted`` - same attempt, same content hash, no new write (200);
    * ``conflict_result``  - same attempt, different content hash (409);
    * ``stale_attempt``    - the attempt is no longer current (409);
    * ``terminal_job``     - the Job is already terminal (409).
    """

    kind: str
    job_id: str | None
    attempt_id: str | None = None
    artifact_id: str | None = None
    sha256: str | None = None
    locator_json: str | None = None
    size_bytes: int | None = None
    wrote: bool = False

    @property
    def accepted(self) -> bool:
        return self.kind in {"accepted", "already_accepted"}


@dataclass(frozen=True)
class BeginResult:
    """Outcome of ``begin``: the action plus the durable facts behind it."""

    action: str  # "execute" | "skip" | "reject"
    attempt_id: str | None
    command_id: str
    job_id: str
    job_state: str
    command_state: str
    created: bool
    reason: str | None = None

    @property
    def skipped(self) -> bool:
        return self.action == "skip"


# --------------------------------------------------------------------------- #
# Artifact file storage
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class _Staged:
    artifact_id: str
    job_id: str
    locator_json: str
    path: Path
    sha256: str
    size_bytes: int


def _result_key(job_id: str, artifact_id: str) -> str:
    """The one relative key layout for a canonical result artifact file.

    Kept as a single function so :meth:`ResultFileStore.stage` and
    :func:`result_locator_json` (used when ``complete`` references a previously
    uploaded artifact) can never drift apart.
    """
    return f"results/{job_id}/{artifact_id}.json"


def _file_locator_json(
    relative_key: str, artifacts: Mapping[str, str] | None = None
) -> str:
    """The Server-owned ``{"kind": "file", "key": ...}`` locator document.

    ``kind``/``key`` are the *store's* addressing of the canonical result bytes
    (``ResultFileStore.locator_key``/``path_for``). ``artifacts`` is the public
    ``artifact`` block (``json``/``txt``/``srt`` -> relative keys) that
    ``server.app`` renders and serves; it is written into the same document so
    the job's ``result_locator_json`` has exactly one authority for both
    readers - the store and the public artifact routes.
    """
    document: dict[str, Any] = {"kind": "file", "key": relative_key}
    if artifacts is not None:
        document["artifacts"] = dict(artifacts)
    return canonical_json(document)


#: The two derived artifacts a canonical result always publishes, plus the
#: optional ``srt`` (public-compat-table section 8: "only advertise artifacts
#: that really exist").
RESULT_JSON_FILENAME = "result.json"
RESULT_TXT_FILENAME = "result.txt"
RESULT_SRT_FILENAME = "result.srt"


def result_locator_json(
    job_id: str, artifact_id: str, artifacts: Mapping[str, str] | None = None
) -> str:
    """Locator document for a result artifact uploaded for ``job_id``.

    ``artifact_id`` is validated against the frozen ``art_`` + 32 hex shape
    (protocol-v1 section 0) before it is used to build a relative key, so a
    caller cannot smuggle a traversal into the key. The returned document is a
    *relative* locator: never an absolute path, a presigned URL or a credential
    (C04).
    """
    if not _ID_RE.match(job_id or "") or not job_id.startswith("tr_"):
        raise store.InvalidInputError(f"bad job id: {job_id!r}")
    if not _ID_RE.match(artifact_id or "") or not artifact_id.startswith("art_"):
        raise store.InvalidInputError(f"bad artifact id: {artifact_id!r}")
    return _file_locator_json(_result_key(job_id, artifact_id), artifacts)


def _write_atomic_bytes(directory: Path, name: str, payload: bytes) -> Path:
    """Write ``payload`` to ``directory/name`` through temp -> fsync -> rename.

    The same crash-safety rule the canonical result file follows: a reader sees
    either the previous file or the whole new one, never a half-written
    rendering. The containing directory is fsynced so the rename itself is
    durable.
    """
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / name
    tmp = target.with_name(target.name + f".tmp-{uuid.uuid4().hex[:12]}")
    with open(tmp, "wb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, target)
    # POSIX-only, same reason as the canonical result write above: Windows refuses
    # to open a directory handle, so the rename durability cannot be asserted
    # there. The payload is already fsync'd.
    if os.name != "nt":
        handle_dir = os.open(str(directory), os.O_RDONLY)
        try:
            os.fsync(handle_dir)
        finally:
            os.close(handle_dir)
    return target


class ResultFileStore:
    """Server-owned artifact files under one configured root.

    The locator that reaches the database is a **relative** key such as
    ``results/<job_id>/<artifact_id>.json``: never an absolute private path, a
    presigned URL or a credential (C04). Bytes are written through
    :meth:`stage`, which is the only writer and always does temp -> ``fsync`` ->
    atomic ``rename``, so a reader either sees the previous object or the whole
    new one.
    """

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root).resolve()

    # -- locator plumbing --------------------------------------------------- #

    def locator_json(self, relative_key: str) -> str:
        return _file_locator_json(relative_key)

    def locator_json_for(self, job_id: str, artifact_id: str) -> str:
        """Locator document for the result artifact ``artifact_id`` of a Job."""
        return _file_locator_json(_result_key(job_id, artifact_id))

    def with_artifacts(self, staged: _Staged, artifacts: Mapping[str, str]) -> _Staged:
        """``staged`` with its locator document carrying the derived artifacts."""
        return _Staged(
            artifact_id=staged.artifact_id,
            job_id=staged.job_id,
            locator_json=_file_locator_json(
                self._relative_key(staged.path), artifacts
            ),
            path=staged.path,
            sha256=staged.sha256,
            size_bytes=staged.size_bytes,
        )

    @staticmethod
    def locator_key(locator_json: str) -> str:
        try:
            parsed = json.loads(locator_json)
        except (TypeError, ValueError) as exc:
            raise store.InvalidInputError("locator is not valid JSON") from exc
        if not isinstance(parsed, dict) or parsed.get("kind") != "file":
            raise store.InvalidInputError("locator is not a file locator")
        key = parsed.get("key")
        if not isinstance(key, str) or not key:
            raise store.InvalidInputError("locator has no key")
        return key

    def path_for(self, locator_json: str) -> Path:
        """Resolve a locator to a path under the root, refusing traversal."""
        key = self.locator_key(locator_json)
        candidate = (self.root / key).resolve()
        if candidate != self.root and self.root not in candidate.parents:
            raise store.InvalidInputError("locator escapes the artifact root")
        return candidate

    # -- staging ------------------------------------------------------------ #

    def stage(
        self,
        job_id: str,
        data: bytes,
        *,
        artifact_id: str | None = None,
        artifacts: Mapping[str, str] | None = None,
    ) -> _Staged:
        """Write ``data`` for ``job_id`` durably and return the staged facts.

        Steps, in this order and never another: temp file in the destination
        directory -> ``flush`` -> ``fsync`` -> ``os.replace`` (atomic rename) ->
        ``fsync`` of the containing directory. The function returns only after
        the bytes are on disk at their final locator, which is what lets the
        caller's short database transaction be the *second* half of the commit.

        ``artifacts`` is the optional public artifact block to embed in the
        locator document (see :func:`_file_locator_json`); the derived ``txt``
        and optional ``srt`` files themselves are written by
        :meth:`write_derived_artifacts` before the database transaction starts.
        """
        if not isinstance(data, (bytes, bytearray)):
            raise store.InvalidInputError("result payload must be bytes")
        _require_text(job_id, "job_id")
        key = _result_key(job_id, artifact_id or new_artifact_id())
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + f".tmp-{uuid.uuid4().hex[:12]}")
        with open(tmp, "wb") as handle:
            handle.write(bytes(data))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        # The containing directory is fsync'd so the rename survives a crash. That
        # idiom is POSIX-only: on Windows ``os.open`` on a directory always fails
        # with EACCES (no FILE_FLAG_BACKUP_SEMANTICS), so an unconditional call
        # made every result write crash there. The payload itself was fsync'd
        # above; on Windows we cannot add the rename guarantee, and we do not
        # pretend to.
        if os.name != "nt":
            directory = os.open(str(path.parent), os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        digest = hashlib.sha256(bytes(data)).hexdigest()
        return _Staged(
            artifact_id=path.stem,
            job_id=job_id,
            locator_json=_file_locator_json(key, artifacts),
            path=path,
            sha256=digest,
            size_bytes=len(data),
        )

    def write_derived_artifacts(self, staged: _Staged) -> dict[str, str]:
        """Write the ``txt`` (and optional ``srt``) siblings of a staged result.

        The canonical bytes are the frozen ``result.json`` document; ``txt`` and
        ``srt`` are *derived* renderings of the **same** document, produced by
        the same pure renderers the legacy normalizer uses
        (``result_normalizer.render_txt``/``render_srt``). They live next to the
        canonical file, under fixed names, so the artifact id of the canonical
        document is unchanged (J4-R1-L1) while the public artifact routes have
        real files to serve.

        Returns the ``{artifact: relative_key}`` block to embed in the locator.
        A result with no segment carrying both endpoints simply has no ``srt``
        key - the route then answers an honest 404 instead of fabricated content
        (public-compat-table section 8).
        """
        canonical = json.loads(staged.path.read_bytes().decode("utf-8"))
        if not isinstance(canonical, dict):  # pragma: no cover - store wrote it
            raise store.InvalidInputError("staged result is not a JSON object")
        directory = staged.path.parent
        prefix = staged.path.stem
        artifacts: dict[str, str] = {"json": self._relative_key(staged.path)}
        txt_name = f"{prefix}.txt"
        _write_atomic_bytes(directory, txt_name, render_txt(canonical).encode("utf-8"))
        artifacts["txt"] = self._relative_key(directory / txt_name)
        srt_body, timed, _skipped = render_srt(canonical)
        if timed > 0:
            srt_name = f"{prefix}.srt"
            _write_atomic_bytes(directory, srt_name, srt_body.encode("utf-8"))
            artifacts["srt"] = self._relative_key(directory / srt_name)
        return artifacts

    def _relative_key(self, path: Path) -> str:
        """``path`` as a POSIX relative key under this store's root."""
        return path.resolve().relative_to(self.root).as_posix()

    def abandon(self, staged: _Staged) -> None:
        """Remove an uncommitted temp/target file (staging failed mid-way)."""
        try:
            staged.path.unlink(missing_ok=True)
        except OSError:  # pragma: no cover - best effort cleanup
            pass

    # -- reading ------------------------------------------------------------ #

    def read(self, locator_json: str, *, expected_sha256: str | None = None) -> bytes:
        """Read an artifact back, verifying the hash before returning it."""
        path = self.path_for(locator_json)
        data = path.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        if expected_sha256 is not None and digest != expected_sha256:
            raise store.StoreError("artifact hash mismatch")
        return data

    def exists(self, locator_json: str, *, expected_sha256: str | None = None) -> bool:
        try:
            self.read(locator_json, expected_sha256=expected_sha256)
        except (OSError, store.StoreError):
            return False
        return True


# --------------------------------------------------------------------------- #
# Accept: Job + command + outbox in one transaction
# --------------------------------------------------------------------------- #


def accept_command(
    database: store.Database,
    *,
    client_id: str,
    source_type: str,
    source_locator_json: str,
    model: str,
    outbox_payload_json: str,
    required_capabilities: Iterable[str] | None = None,
    metadata_json: str = "{}",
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
    command_id: str | None = None,
    created_at: str | None = None,
    _fail_after: str | None = None,
) -> dict[str, Any]:
    """Durably accept one execution command: ``jobs`` + ``execution_commands``
    + ``outbox(kind='command')`` in ONE ``BEGIN IMMEDIATE`` transaction.

    Returns ``{"job": <job row>, "created": bool, "command_id": str|None,
    "outbox_id": str|None}``. On an idempotent replay (same
    ``(client_id, idempotency_key)`` and same fingerprint) the winner's Job is
    returned with ``created=False`` and *nothing* is written - the loser's whole
    transaction, including its command and publish intent, is rolled back, so
    there is never a second Job, a second command or a second publish intent.
    A reused key with a different fingerprint raises
    :class:`store.IdempotencyConflictError` and writes nothing.

    ``_fail_after`` is test-only fault injection ("job" / "command" / "outbox"):
    it raises after that insert to prove the three writes share one transaction.
    It is not a production seam and has no effect unless explicitly passed.

    This is the store entry point the J5 public create paths call for every
    channel (upload/url/garage); ``Database.create_job`` remains only for the
    legacy facade surface used by the isolated compatibility tests.
    """
    _require_text(client_id, "client_id")
    _require_text(model, "model")
    _require_text(outbox_payload_json, "outbox_payload_json")
    _require_text(source_locator_json, "source_locator_json")
    if source_type not in SOURCE_TYPES:
        raise store.InvalidInputError(f"unknown source_type: {source_type!r}")
    if idempotency_key is not None:
        _require_text(idempotency_key, "idempotency_key")
    if _fail_after not in (None, "job", "command", "outbox"):
        raise store.InvalidInputError(f"unknown fault-injection point: {_fail_after!r}")
    capabilities = _require_capabilities(required_capabilities)

    new_job = job_id or "tr_" + uuid.uuid4().hex
    new_command = command_id or new_command_id()
    now = created_at or store.utc_now_iso()
    outbox_id = "ob_" + new_job[3:]

    def work(connection: sqlite3.Connection) -> dict[str, Any]:
        existing = store.Database._idempotent_match(
            connection, client_id, idempotency_key, request_fingerprint
        )
        if existing is not None:
            command = get_command_for_job(connection, existing["id"])
            return {
                "job": existing,
                "created": False,
                "command_id": command["id"] if command else None,
                "outbox_id": None,
            }

        try:
            connection.execute(
                "INSERT INTO jobs ("
                "id, client_id, idempotency_key, request_fingerprint, source_type,"
                " source_locator_json, filename, size_bytes, input_sha256, model, language,"
                " diarize, min_speakers, max_speakers, metadata_json, status, progress,"
                " created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'queued',0,?,?)",
                (
                    new_job,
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
            if not store.Database._is_idempotency_conflict(exc):
                raise store.StoreError(f"could not persist job: {exc}") from exc
            winner = store.Database._idempotent_match(
                connection, client_id, idempotency_key, request_fingerprint
            )
            if winner is None:  # pragma: no cover - defensive
                raise store.StoreError(f"could not persist job: {exc}") from exc
            command = get_command_for_job(connection, winner["id"])
            return {
                "job": winner,
                "created": False,
                "command_id": command["id"] if command else None,
                "outbox_id": None,
            }
        if _fail_after == "job":  # pragma: no cover - test-only branch
            raise store.StoreError("injected failure after jobs insert")

        connection.execute(
            "INSERT INTO execution_commands (id, job_id, protocol_version,"
            " required_capabilities_json, state, created_at, updated_at)"
            " VALUES (?,?,?,?, 'pending', ?, ?)",
            (new_command, new_job, PROTOCOL_VERSION, canonical_json(capabilities), now, now),
        )
        if _fail_after == "command":  # pragma: no cover - test-only branch
            raise store.StoreError("injected failure after execution_commands insert")

        connection.execute(
            "INSERT INTO outbox (id, job_id, kind, payload_json, attempts,"
            " next_attempt_at, status, created_at, command_id) VALUES (?,?,?,?,0,?,?,?,?)",
            (
                outbox_id,
                new_job,
                "command",
                outbox_payload_json,
                0.0,
                store.OUTBOX_PENDING,
                now,
                new_command,
            ),
        )
        if _fail_after == "outbox":  # pragma: no cover - test-only branch
            raise store.StoreError("injected failure after outbox insert")

        return {
            "job": store.Database._job_row(connection, new_job),
            "created": True,
            "command_id": new_command,
            "outbox_id": outbox_id,
        }

    return database._write(work)


# --------------------------------------------------------------------------- #
# begin / attempt lifecycle
# --------------------------------------------------------------------------- #


def get_command(connection: sqlite3.Connection, command_id: str) -> dict[str, Any] | None:
    """Lock-free command lookup (callers already hold the store lock)."""
    return _row(connection, "SELECT * FROM execution_commands WHERE id=?", (command_id,))


def get_command_for_job(connection: sqlite3.Connection, job_id: str) -> dict[str, Any] | None:
    return _row(connection, "SELECT * FROM execution_commands WHERE job_id=?", (job_id,))


def get_attempt(connection: sqlite3.Connection, attempt_id: str) -> dict[str, Any] | None:
    return _row(connection, "SELECT * FROM attempts WHERE id=?", (attempt_id,))


def list_attempts(connection: sqlite3.Connection, command_id: str) -> list[dict[str, Any]]:
    rows = connection.execute(
        "SELECT * FROM attempts WHERE command_id=? ORDER BY created_at, id", (command_id,)
    ).fetchall()
    return [dict(row) for row in rows]


def get_artifact(connection: sqlite3.Connection, artifact_id: str) -> dict[str, Any] | None:
    return _row(connection, "SELECT * FROM result_artifacts WHERE id=?", (artifact_id,))


def list_artifacts(connection: sqlite3.Connection, job_id: str) -> list[dict[str, Any]]:
    rows = connection.execute(
        "SELECT * FROM result_artifacts WHERE job_id=? ORDER BY created_at, id", (job_id,)
    ).fetchall()
    return [dict(row) for row in rows]


# -- locked reads (the public surface for the internal HTTP layer) ----------- #
#
# The internal routes never touch a connection: they call these Database-level
# readers, which run on the store's single read path (same connection, same
# RLock). They are lookups, not decisions.


def read_command(database: store.Database, command_id: str) -> dict[str, Any] | None:
    """The command row, or ``None`` (crash-recovery query, begin diagnostics)."""
    return database._read(lambda connection: get_command(connection, command_id))


def read_attempt(database: store.Database, attempt_id: str) -> dict[str, Any] | None:
    """One attempt row, or ``None`` for an unknown id."""
    return database._read(lambda connection: get_attempt(connection, attempt_id))


def read_command_for_job(database: store.Database, job_id: str) -> dict[str, Any] | None:
    """The canonical command of ``job_id``, or ``None`` for a legacy Job."""
    return database._read(lambda connection: get_command_for_job(connection, job_id))


def read_attempt_history(database: store.Database, command_id: str) -> list[dict[str, Any]]:
    """Every attempt of one command, oldest first (the recovery view)."""
    return database._read(lambda connection: list_attempts(connection, command_id))


def read_committed_artifact(
    database: store.Database, attempt_id: str
) -> dict[str, Any] | None:
    """The attempt's ``committed`` result artifact row, if a result was accepted.

    Used by the recovery query so a redelivered command can be answered with
    "already accepted, hash X" without re-running anything (protocol-v1
    section 8).
    """

    def work(connection: sqlite3.Connection) -> dict[str, Any] | None:
        return _row(
            connection,
            "SELECT * FROM result_artifacts WHERE attempt_id=? AND state='committed'",
            (attempt_id,),
        )

    return database._read(work)


def _active_attempt(connection: sqlite3.Connection, command_id: str) -> dict[str, Any] | None:
    return _row(
        connection,
        "SELECT * FROM attempts WHERE command_id=? AND state='active'",
        (command_id,),
    )


# --------------------------------------------------------------------------- #
# Public progress read path (J5, public-compat-table section 6.2)
# --------------------------------------------------------------------------- #

#: Job-document progress on the **new execution plane**. ``jobs.progress`` is a
#: legacy projection column (``NOT NULL DEFAULT 0``), so it cannot express
#: "unknown" for a Job created by this plane. The authority is
#: ``attempts.reported_progress`` (nullable; ``NULL`` means the Worker has not
#: reported anything), which is what this read path resolves.
_EXECUTION_PLANE = "execution"
_LEGACY_PLANE = "legacy"


def job_progress_plane(connection: sqlite3.Connection, job_id: str) -> str:
    """``"execution"`` when the Job has an ``execution_commands`` row, else ``"legacy"``.

    The discriminators are **row-level facts**, not a code constant, an id
    prefix or a timestamp (CB-OPEN-01/03, public-compat-table section 6.2):
    every Job created by the new public create path has exactly one command row
    (``execution_commands_job`` is a unique index), and a Job migrated in from
    the old facade has none - because 003/004 contain no data migration.
    """
    row = connection.execute(
        "SELECT 1 FROM execution_commands WHERE job_id=?", (job_id,)
    ).fetchone()
    return _EXECUTION_PLANE if row is not None else _LEGACY_PLANE


def _progress_for_job(connection: sqlite3.Connection, row: Mapping[str, Any]) -> float | None:
    """The public ``progress`` value for one Job row, or ``None`` for unknown.

    Resolution order is fixed by public-compat-table section 6.2:

    * new-plane Job -> the most recent attempt's ``reported_progress``
      (``NULL`` = never reported = unknown -> ``None``);
    * legacy Job -> its historical ``jobs.progress`` value (read-only).

    A real ``0.0`` is preserved as ``0.0``; it is never conflated with unknown.
    """
    job_id = row.get("id")
    if not isinstance(job_id, str) or not job_id:
        return _legacy_progress(row)
    if job_progress_plane(connection, job_id) == _EXECUTION_PLANE:
        attempt = connection.execute(
            "SELECT reported_progress FROM attempts WHERE job_id=?"
            " ORDER BY created_at DESC, id DESC LIMIT 1",
            (job_id,),
        ).fetchone()
        if attempt is None or attempt["reported_progress"] is None:
            return None
        return float(attempt["reported_progress"])
    return _legacy_progress(row)


def _legacy_progress(row: Mapping[str, Any]) -> float | None:
    """The historical ``jobs.progress`` value, or ``None`` when unreadable."""
    raw = row.get("progress")
    if raw is None:
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):  # pragma: no cover - the column is REAL
        return None


def read_job_progress(database: store.Database, job_id: str) -> float | None:
    """Public ``progress`` for one Job id (``None`` = unknown), or ``None``."""
    def work(connection: sqlite3.Connection) -> float | None:
        row = store.Database._job_row_or_none(connection, job_id)
        if row is None:
            return None
        return _progress_for_job(connection, row)

    return database._read(work)


def read_job_progress_map(
    database: store.Database, job_ids: Sequence[str]
) -> dict[str, float | None]:
    """``{job_id: progress-or-None}`` for a page of Jobs, in one lock hold.

    The list route renders a page of Job documents; resolving each row with its
    own locked read would take the store lock once per Job. This batch resolves
    the same row-level decision for every id inside one short read - no file or
    network I/O, and no second writer.
    """
    ids = [job_id for job_id in job_ids if isinstance(job_id, str) and job_id]
    if not ids:
        return {}

    def work(connection: sqlite3.Connection) -> dict[str, float | None]:
        resolved: dict[str, float | None] = {}
        for job_id in ids:
            row = store.Database._job_row_or_none(connection, job_id)
            if row is None:  # pragma: no cover - ids came from committed rows
                continue
            resolved[job_id] = _progress_for_job(connection, row)
        return resolved

    return database._read(work)


def is_new_execution_plane(database: store.Database, job_id: str) -> bool:
    """Whether ``job_id`` is a Job of the new execution plane (has a command)."""
    def work(connection: sqlite3.Connection) -> bool:
        return job_progress_plane(connection, job_id) == _EXECUTION_PLANE

    return bool(database._read(work))


def is_current_attempt(
    database: store.Database, attempt_id: str
) -> dict[str, Any] | None:
    """Return the attempt row iff it is current, else ``None``.

    ``is_current`` (protocol-v1 section 5) means: the attempt exists, its state
    is ``active``, it is the active attempt of its command (the partial unique
    index makes that unique), and its Job is not terminal. There is deliberately
    no time comparison: no expiry column exists, so a long-running current
    attempt stays current until a *delivery fact* supersedes it.
    """

    def work(connection: sqlite3.Connection) -> dict[str, Any] | None:
        attempt = get_attempt(connection, attempt_id)
        if attempt is None or attempt["state"] != "active":
            return None
        active = _active_attempt(connection, attempt["command_id"])
        if active is None or active["id"] != attempt_id:
            return None
        job = store.Database._job_row_or_none(connection, attempt["job_id"])
        if job is None or job["status"] in TERMINAL_STATES:
            return None
        return attempt

    return database._read(work)


def attempt_authorization(database: store.Database, attempt_id: str) -> ResultOutcome:
    """Classify one attempt-scoped write request (protocol-v1 section 5).

    This is the *shared authorization predicate* the internal routes use before
    they do any work: ``"accepted"`` means the attempt is current (active, the
    active attempt of its command, and its Job is not terminal); otherwise the
    result is ``"terminal_job"`` (the Job is already terminal) or
    ``"stale_attempt"`` (unknown, superseded, done, failed, or no longer the
    active attempt).

    It is the same rule ``report_progress``/``submit_result``/``fail_attempt``
    apply inside their own transactions - exposed as a read so a route that only
    *reads* (for example the short-lived source authorization) can answer
    exactly the same way instead of growing a second interpretation.
    """

    _require_text(attempt_id, "attempt_id")

    def work(connection: sqlite3.Connection) -> ResultOutcome:
        attempt = get_attempt(connection, attempt_id)
        if attempt is None:
            return ResultOutcome("stale_attempt", None, attempt_id)
        job_id = str(attempt["job_id"])
        job = store.Database._job_row_or_none(connection, job_id)
        if job is None or job["status"] in TERMINAL_STATES:
            return ResultOutcome("terminal_job", job_id, attempt_id)
        active = _active_attempt(connection, str(attempt["command_id"]))
        if attempt["state"] != "active" or active is None or active["id"] != attempt_id:
            return ResultOutcome("stale_attempt", job_id, attempt_id)
        return ResultOutcome("accepted", job_id, attempt_id)

    return database._read(work)


def _delivery_matches(attempt: Mapping[str, Any], delivery_count: int, redelivered: int) -> bool:
    """Rule 3: same worker+incarnation AND identical observed delivery facts."""
    recorded_count = attempt.get("broker_delivery_count")
    recorded_redelivered = attempt.get("broker_redelivered")
    if recorded_count is None:
        return False
    return int(recorded_count) == delivery_count and int(recorded_redelivered) == redelivered


def begin_attempt(
    database: store.Database,
    *,
    command_id: str,
    job_id: str,
    worker_id: str,
    incarnation: str,
    start_request_id: str,
    delivery_count: int,
    redelivered: bool,
    capabilities: Iterable[str] | None = None,
    broker_stream: str | None = None,
    broker_consumer: str | None = None,
    now: str | None = None,
) -> BeginResult:
    """Authorize (or refuse) one execution; the ONLY attempt creator.

    Decision order is protocol-v1 section 4 and is not reorderable:

    1. command terminal or Job terminal -> ``skip`` and **no attempt row**;
    2. ``(worker_id, incarnation, start_request_id)`` replay -> the same
       ``attempt_id``, after checking it belongs to this command/Job (a mismatch
       raises :class:`AttemptIdentityReusedError`);
    3. an existing ``active`` attempt of the SAME worker+incarnation whose
       recorded delivery facts EQUAL this begin's facts -> that attempt (the same
       broker delivery, replayed);
    4. otherwise -> one transaction that supersedes the old active attempt and
       inserts the new ``active`` one. A different incarnation never matches
       rule 3.

    The partial unique index ``attempts_one_active_per_command`` is the
    database-level guarantee for rule 5, so a concurrent second active attempt
    cannot exist even if the application logic were wrong.
    """
    _require_text(command_id, "command_id")
    _require_text(job_id, "job_id")
    _require_text(worker_id, "worker_id")
    _require_text(incarnation, "incarnation")
    _require_text(start_request_id, "start_request_id")
    delivery, re_delivered = _require_delivery_facts(delivery_count, redelivered)
    _require_capabilities(capabilities)  # shape check only; facts stay per-request
    moment = now or store.utc_now_iso()

    def work(connection: sqlite3.Connection) -> BeginResult:
        command = get_command(connection, command_id)
        if command is None:
            raise store.JobNotFoundError(f"unknown command {command_id!r}")
        if command["job_id"] != job_id:
            raise store.InvalidInputError("command does not belong to the given job")
        job = store.Database._require_job(connection, job_id)

        command_state = str(command["state"])
        job_state = str(job["status"])
        if command_state in COMMAND_TERMINAL_STATES or job_state in TERMINAL_STATES:
            return BeginResult(
                action="skip",
                attempt_id=None,
                command_id=command_id,
                job_id=job_id,
                job_state=job_state,
                command_state=command_state,
                created=False,
                reason="terminal",
            )

        replay = _row(
            connection,
            "SELECT * FROM attempts WHERE worker_id=? AND incarnation=?"
            " AND start_request_id=?",
            (worker_id, incarnation, start_request_id),
        )
        if replay is not None:
            if replay["command_id"] != command_id or replay["job_id"] != job_id:
                raise AttemptIdentityReusedError(
                    "start_request_id_reused_for_other_command"
                )
            return BeginResult(
                action="execute",
                attempt_id=str(replay["id"]),
                command_id=command_id,
                job_id=job_id,
                job_state=job_state,
                command_state=command_state,
                created=False,
                reason="replay",
            )

        active = _active_attempt(connection, command_id)
        if (
            active is not None
            and active["worker_id"] == worker_id
            and active["incarnation"] == incarnation
            and _delivery_matches(active, delivery, re_delivered)
        ):
            connection.execute(
                "UPDATE attempts SET updated_at=? WHERE id=?", (moment, active["id"])
            )
            return BeginResult(
                action="execute",
                attempt_id=str(active["id"]),
                command_id=command_id,
                job_id=job_id,
                job_state=job_state,
                command_state=command_state,
                created=False,
                reason="same_delivery",
            )

        if active is not None:
            connection.execute(
                "UPDATE attempts SET state='superseded', updated_at=?, settled_at=?"
                " WHERE id=? AND state='active'",
                (moment, moment, active["id"]),
            )

        attempt_id = new_attempt_id()
        connection.execute(
            "INSERT INTO attempts (id, command_id, job_id, worker_id, incarnation,"
            " start_request_id, state, broker_stream, broker_consumer,"
            " broker_delivery_count, broker_redelivered, reported_progress,"
            " created_at, updated_at, last_activity_at)"
            " VALUES (?,?,?,?,?,?, 'active', ?,?,?,?, NULL, ?,?, NULL)",
            (
                attempt_id,
                command_id,
                job_id,
                worker_id,
                incarnation,
                start_request_id,
                broker_stream,
                broker_consumer,
                delivery,
                re_delivered,
                moment,
                moment,
            ),
        )
        if command_state == "pending":
            # puback missing from the record but the delivery is real: the
            # authenticated Worker observed it, so the command is `sent`. One
            # direction only - never back up from a terminal state.
            connection.execute(
                "UPDATE execution_commands SET state='sent', sent_at=COALESCE(sent_at, ?),"
                " updated_at=? WHERE id=? AND state='pending'",
                (moment, moment, command_id),
            )
            command_state = "sent"
        if job_state == "submitting":
            connection.execute(
                "UPDATE jobs SET status='processing', started_at=COALESCE(started_at, ?),"
                " updated_at=? WHERE id=? AND status='submitting'",
                (moment, moment, job_id),
            )
            job_state = "processing"

        return BeginResult(
            action="execute",
            attempt_id=attempt_id,
            command_id=command_id,
            job_id=job_id,
            job_state=job_state,
            command_state=command_state,
            created=True,
            reason="new_delivery",
        )

    return database._write(work)


# --------------------------------------------------------------------------- #
# progress (observation only)
# --------------------------------------------------------------------------- #


def report_progress(
    database: store.Database,
    *,
    attempt_id: str,
    progress: float,
    now: str | None = None,
) -> ResultOutcome:
    """Record ``reported_progress`` for a **current** attempt.

    Accepted progress changes observation only (protocol-v1 section 5): it does
    not affect authorization, does not renew a broker delivery and does not by
    itself prevent a stall judgement. A non-current attempt or a terminal Job is
    refused and nothing is written.
    """
    if isinstance(progress, bool) or not isinstance(progress, (int, float)):
        raise store.InvalidInputError("progress must be a number")
    value = float(progress)
    if not 0.0 <= value <= 1.0:
        raise store.InvalidInputError("progress must be within 0..1")
    moment = now or store.utc_now_iso()

    def work(connection: sqlite3.Connection) -> ResultOutcome:
        attempt = get_attempt(connection, attempt_id)
        if attempt is None:
            return ResultOutcome("stale_attempt", None, attempt_id)
        job = store.Database._job_row_or_none(connection, attempt["job_id"])
        if job is None or job["status"] in TERMINAL_STATES:
            return ResultOutcome("terminal_job", attempt["job_id"], attempt_id)
        active = _active_attempt(connection, attempt["command_id"])
        if attempt["state"] != "active" or active is None or active["id"] != attempt_id:
            return ResultOutcome("stale_attempt", attempt["job_id"], attempt_id)
        connection.execute(
            "UPDATE attempts SET reported_progress=?, last_activity_at=?, updated_at=?"
            " WHERE id=?",
            (value, moment, moment, attempt_id),
        )
        return ResultOutcome("accepted", attempt["job_id"], attempt_id)

    return database._write(work)


# --------------------------------------------------------------------------- #
# result: artifact + canonical state in one short transaction
# --------------------------------------------------------------------------- #


def submit_result(
    database: store.Database,
    *,
    attempt_id: str,
    file_store: ResultFileStore,
    inline_result_json: str | bytes | None = None,
    staged_locator_json: str | None = None,
    sha256: str | None = None,
    size_bytes: int | None = None,
    result_schema_version: str = RESULT_SCHEMA_VERSION,
    now: str | None = None,
) -> ResultOutcome:
    """Commit a canonical result for ``attempt_id``; the fixed commit order.

    Order (protocol-v1 section 8, schema-design section 5.2) - not reorderable:

    1. current-attempt + payload/hash/size validation. A non-current attempt
       returns ``stale_attempt`` and a terminal Job returns ``terminal_job``;
       neither touches canonical state. A repeat with the same hash returns
       ``already_accepted`` with no new write, a different hash returns
       ``conflict_result``.
    2. the artifact bytes go to disk first: temp -> ``fsync`` -> atomic rename.
    3. ONE short transaction: a ``committed`` ``result_artifacts`` row, any
       previously uncommitted ``staged`` rows of this attempt become ``orphan``,
       and ``jobs.result_locator_json``/``result_sha256``/
       ``result_schema_version`` + ``status='completed'`` + ``completed_at``,
       command ``satisfied``, attempt ``done`` all move together.
    4. only then does the caller return 200 and the Worker ACK.

    Consequence: a Job can never be ``completed`` without a committed artifact
    row whose file exists and whose sha256 matches. If the database transaction
    fails after the rename, the file is an orphan with no row - the Job stays
    ``processing`` and a redelivery produces a new attempt and a new
    ``artifact_id``/locator (schema-design section 5.2); the orphan is a
    retention candidate, never the Job's result.
    """
    _require_text(attempt_id, "attempt_id")
    _require_text(result_schema_version, "result_schema_version")
    if (inline_result_json is None) == (staged_locator_json is None):
        raise store.InvalidInputError(
            "provide exactly one of inline_result_json / staged_locator_json"
        )
    moment = now or store.utc_now_iso()

    if inline_result_json is not None:
        data = (
            inline_result_json.encode("utf-8")
            if isinstance(inline_result_json, str)
            else bytes(inline_result_json)
        )
        if len(data) > MAX_INLINE_RESULT_BYTES:
            raise ResultTooLargeError("inline result exceeds the 1 MiB budget")
        # The shared canonical gate (J4-R1-01): schema before any file I/O.
        _require_canonical_result_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        # Cheap pre-checks BEFORE any file I/O: a stale attempt, a terminal Job
        # or an already-accepted hash must not even produce a temp file.
        early, job_id = _precheck(database, attempt_id, digest)
        if early is not None:
            return early
        staged = file_store.stage(job_id, data)
        # The public artifact block is part of the SAME durable result: the
        # derived txt/srt files are written and fsynced here, before the short
        # database transaction, and the committed locator names them so
        # ``/result`` and ``/artifact/*`` cannot advertise a file that is not
        # there (public-compat-table section 8).
        staged = file_store.with_artifacts(
            staged, file_store.write_derived_artifacts(staged)
        )
    else:
        locator = _require_text(staged_locator_json, "staged_locator_json")
        digest = _require_sha256(sha256)
        if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
            raise store.InvalidInputError("size_bytes must be a non-negative integer")
        early, job_id = _precheck(database, attempt_id, digest)
        if early is not None:
            return early
        # The upload arrives from the Worker: the Server verifies the bytes it
        # actually has before accepting the declared hash - and then applies the
        # SAME canonical gate as the inline path (J4-R1-01), so the artifact route
        # cannot commit a payload the inline route would refuse.
        uploaded = file_store.read(locator, expected_sha256=digest)
        if len(uploaded) != size_bytes:
            raise store.InvalidInputError(
                "size_bytes does not match the uploaded result bytes"
            )
        _require_canonical_result_bytes(uploaded)
        artifact_id = file_store.path_for(locator).stem
        staged = _Staged(
            artifact_id=artifact_id,
            job_id=job_id,
            locator_json=locator,
            path=file_store.path_for(locator),
            sha256=digest,
            size_bytes=size_bytes,
        )
        # J4-R1-L1: the committed artifact id is the id ``result-artifact``
        # answered with (the file name), and the derived artifacts are written
        # for that same id before the commit.
        staged = file_store.with_artifacts(
            staged, file_store.write_derived_artifacts(staged)
        )

    def work(connection: sqlite3.Connection) -> ResultOutcome:
        return _commit_result_row(
            connection,
            attempt_id=attempt_id,
            staged=staged,
            result_schema_version=result_schema_version,
            moment=moment,
        )

    return database._write(work)


def stage_result_upload(
    database: store.Database,
    *,
    attempt_id: str,
    data: bytes | bytearray,
    file_store: ResultFileStore,
) -> ResultOutcome:
    """Durably stage uploaded result bytes for a **current** attempt.

    The artifact path of protocol-v1 section 8: the Worker streams a large
    result with ``result-artifact`` and references the returned ``artifact_id``
    when it calls ``complete``. Order here is the same fixed order
    :func:`submit_result` uses - authorization first, bytes second:

    1. :func:`attempt_authorization`: a non-current attempt is refused and a
       terminal Job is refused, and in either case **no byte is written**;
    2. the bytes go through :meth:`ResultFileStore.stage` (temp -> ``fsync`` ->
       atomic rename) at the deterministic ``results/<job>/<artifact>.json``
       locator that :func:`result_locator_json` recomputes for ``complete``.

    No database row is written here: the staged file only becomes a canonical
    result in :func:`complete_uploaded_result`, which is where the committed
    artifact row and the Job's result columns appear together. A staged file
    that is never completed has no row and is an ordinary retention candidate
    (it can never be read as this Job's result), which is why an interrupted
    upload cannot produce "completed but no artifact".
    """
    if not isinstance(data, (bytes, bytearray)):
        raise store.InvalidInputError("result payload must be bytes")
    payload = bytes(data)
    if len(payload) > MAX_RESULT_ARTIFACT_BYTES:
        raise ResultTooLargeError("result artifact exceeds the upload budget")
    permission = attempt_authorization(database, attempt_id)
    if permission.kind != "accepted" or permission.job_id is None:
        return permission
    # The same canonical gate as the inline path (J4-R1-01): an invalid artifact
    # is refused before it is written, so a Worker cannot stage bytes that
    # ``complete`` would have to accept unchecked.
    _require_canonical_result_bytes(payload)
    staged = file_store.stage(permission.job_id, payload)
    staged = file_store.with_artifacts(
        staged, file_store.write_derived_artifacts(staged)
    )
    return ResultOutcome(
        "staged",
        permission.job_id,
        attempt_id,
        artifact_id=staged.artifact_id,
        sha256=staged.sha256,
        locator_json=staged.locator_json,
        size_bytes=staged.size_bytes,
        wrote=True,
    )


def complete_uploaded_result(
    database: store.Database,
    *,
    attempt_id: str,
    file_store: ResultFileStore,
    artifact_id: str,
    sha256: str,
    size_bytes: int,
    result_schema_version: str = RESULT_SCHEMA_VERSION,
    now: str | None = None,
) -> ResultOutcome:
    """Commit a previously uploaded artifact as the canonical result.

    ``complete``'s artifact branch: the Worker references the ``artifact_id`` it
    received from ``result-artifact`` together with the ``sha256``/``size_bytes``
    the Server reported. The locator is **recomputed** from the attempt's Job and
    the artifact id (never taken from the request), and the bytes on disk are
    verified against the declared hash before :func:`submit_result` runs its
    fixed commit order. A missing or mismatched upload is ``invalid_payload``:
    the Worker re-uploads rather than completing with bytes the Server cannot
    account for.
    """
    _require_sha256(sha256)
    if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
        raise store.InvalidInputError("size_bytes must be a non-negative integer")
    attempt = read_attempt(database, attempt_id)
    if attempt is None:
        # Unknown attempt: the submit path answers stale_attempt, which is the
        # honest classification (it is not current because it does not exist).
        return ResultOutcome("stale_attempt", None, attempt_id)
    locator = result_locator_json(str(attempt["job_id"]), artifact_id)
    try:
        file_store.read(locator, expected_sha256=sha256)
    except (OSError, store.StoreError) as exc:
        raise store.InvalidInputError("uploaded result artifact is unavailable") from exc
    return submit_result(
        database,
        attempt_id=attempt_id,
        file_store=file_store,
        staged_locator_json=locator,
        sha256=sha256,
        size_bytes=size_bytes,
        result_schema_version=result_schema_version,
        now=now,
    )


def _attempt_row(database: store.Database, attempt_id: str) -> dict[str, Any]:
    attempt = database._read(lambda connection: get_attempt(connection, attempt_id))
    if attempt is None:
        raise store.JobNotFoundError(f"unknown attempt {attempt_id!r}")
    return attempt


def _precheck(
    database: store.Database, attempt_id: str, digest: str
) -> tuple[ResultOutcome | None, str]:
    """Classify current/terminal/idempotent BEFORE any file write.

    Returns ``(early_outcome, job_id)``: a non-``None`` outcome means "answer
    this without writing anything" (stale attempt, terminal Job, already
    accepted, conflict). ``job_id`` is returned so the caller can stage bytes at
    the job-derived locator without a second read.
    """

    def work(connection: sqlite3.Connection) -> tuple[ResultOutcome | None, str]:
        attempt = get_attempt(connection, attempt_id)
        if attempt is None:
            return ResultOutcome("stale_attempt", None, attempt_id), ""
        job_id = str(attempt["job_id"])
        job = store.Database._job_row_or_none(connection, job_id)
        active = _active_attempt(connection, str(attempt["command_id"]))
        current = (
            attempt["state"] == "active"
            and active is not None
            and active["id"] == attempt_id
            and job is not None
            and job["status"] not in TERMINAL_STATES
        )
        if current:
            return None, job_id
        return _classify_non_current(connection, attempt, job, digest), job_id

    return database._read(work)


def _classify_non_current(
    connection: sqlite3.Connection,
    attempt: Mapping[str, Any],
    job: Mapping[str, Any] | None,
    digest: str | None,
) -> ResultOutcome:
    """Terminal-Job / already-accepted / conflict classification.

    Order matters: "already accepted" (same attempt, same hash) is checked
    before the generic terminal answer, so a redelivered message after
    commit+ACK-loss is acknowledged as ``already_accepted`` instead of being
    reported as a conflict (protocol-v1 section 8).
    """
    job_id = str(attempt["job_id"])
    attempt_id = str(attempt["id"])
    committed = _row(
        connection,
        "SELECT * FROM result_artifacts WHERE attempt_id=? AND state='committed'",
        (attempt_id,),
    )
    if committed is not None:
        if digest is None or committed["sha256"] == digest:
            return ResultOutcome(
                "already_accepted",
                job_id,
                attempt_id,
                artifact_id=str(committed["id"]),
                sha256=str(committed["sha256"]),
                locator_json=str(committed["storage_locator_json"]),
                size_bytes=int(committed["size_bytes"]),
                wrote=False,
            )
        return ResultOutcome(
            "conflict_result",
            job_id,
            attempt_id,
            artifact_id=str(committed["id"]),
            sha256=str(committed["sha256"]),
        )
    if job is not None and job["status"] in TERMINAL_STATES:
        return ResultOutcome("terminal_job", job_id, attempt_id)
    return ResultOutcome("stale_attempt", job_id, attempt_id)


def _commit_result_row(
    connection: sqlite3.Connection,
    *,
    attempt_id: str,
    staged: _Staged,
    result_schema_version: str,
    moment: str,
) -> ResultOutcome:
    """The one result transaction: artifact row + Job + command + attempt."""
    attempt = get_attempt(connection, attempt_id)
    if attempt is None:
        return ResultOutcome("stale_attempt", staged.job_id, attempt_id)
    job_id = str(attempt["job_id"])
    job = store.Database._job_row_or_none(connection, job_id)
    active = _active_attempt(connection, str(attempt["command_id"]))
    current = (
        attempt["state"] == "active"
        and active is not None
        and active["id"] == attempt_id
        and job is not None
        and job["status"] not in TERMINAL_STATES
    )
    if not current:
        return _classify_non_current(connection, attempt, job, staged.sha256)

    existing = _row(
        connection,
        "SELECT * FROM result_artifacts WHERE attempt_id=? AND sha256=?",
        (attempt_id, staged.sha256),
    )
    if existing is not None and existing["state"] == "committed":
        return ResultOutcome(
            "already_accepted",
            job_id,
            attempt_id,
            artifact_id=str(existing["id"]),
            sha256=str(existing["sha256"]),
            locator_json=str(existing["storage_locator_json"]),
            size_bytes=int(existing["size_bytes"]),
            wrote=False,
        )

    connection.execute(
        "INSERT INTO result_artifacts (id, job_id, attempt_id, state,"
        " storage_locator_json, sha256, size_bytes, result_schema_version,"
        " created_at, committed_at) VALUES (?,?,?, 'committed', ?,?,?,?,?,?)",
        (
            staged.artifact_id,
            job_id,
            attempt_id,
            staged.locator_json,
            staged.sha256,
            staged.size_bytes,
            result_schema_version,
            moment,
            moment,
        ),
    )
    # Uploads that never became canonical are retention candidates, not results.
    connection.execute(
        "UPDATE result_artifacts SET state='orphan'"
        " WHERE attempt_id=? AND state='staged' AND id<>?",
        (attempt_id, staged.artifact_id),
    )
    connection.execute(
        "UPDATE jobs SET result_locator_json=?, result_sha256=?,"
        " result_schema_version=?, status='completed', completed_at=?,"
        " reconcile_after=NULL, updated_at=? WHERE id=?",
        (
            staged.locator_json,
            staged.sha256,
            result_schema_version,
            moment,
            moment,
            job_id,
        ),
    )
    connection.execute(
        "UPDATE execution_commands SET state='satisfied', settled_at=?,"
        " settle_reason='result_accepted', updated_at=? WHERE id=?",
        (moment, moment, attempt["command_id"]),
    )
    connection.execute(
        "UPDATE attempts SET state='done', settled_at=?, updated_at=?, last_activity_at=?"
        " WHERE id=?",
        (moment, moment, moment, attempt_id),
    )
    connection.execute(
        "UPDATE outbox SET status=?, sent_at=COALESCE(sent_at, ?), last_error=NULL"
        " WHERE command_id=? AND status IN (?, ?)",
        (
            store.OUTBOX_DONE,
            moment,
            attempt["command_id"],
            store.OUTBOX_PENDING,
            store.OUTBOX_PROCESSING,
        ),
    )
    return ResultOutcome(
        "accepted",
        job_id,
        attempt_id,
        artifact_id=staged.artifact_id,
        sha256=staged.sha256,
        locator_json=staged.locator_json,
        size_bytes=staged.size_bytes,
        wrote=True,
    )


# --------------------------------------------------------------------------- #
# failure and settlement
# --------------------------------------------------------------------------- #


def fail_attempt(
    database: store.Database,
    *,
    attempt_id: str,
    error_class: str,
    retryable: bool = False,
    public_code: str = "upstream_failed",
    message: str = "pipeline failed",
    now: str | None = None,
) -> ResultOutcome:
    """Record a **permanent** failure: Job ``failed``, command ``failed``,
    attempt ``failed`` in one transaction.

    A transient failure is not durable canonical state (protocol-v1 section 9:
    the Worker NAKs and the broker redelivers), so it does not belong here: it
    would consume the attempt and change the public Job status without a
    permanent cause. ``retryable`` is recorded in the public error envelope
    only; a terminal Job still refuses the write.
    """
    _require_text(error_class, "error_class")
    _require_text(public_code, "public_code")
    _require_text(message, "message")
    moment = now or store.utc_now_iso()
    error_json = canonical_json(
        {"code": public_code, "message": message, "retryable": bool(retryable)}
    )

    def work(connection: sqlite3.Connection) -> ResultOutcome:
        attempt = get_attempt(connection, attempt_id)
        if attempt is None:
            return ResultOutcome("stale_attempt", None, attempt_id)
        job_id = str(attempt["job_id"])
        job = store.Database._job_row_or_none(connection, job_id)
        if job is None or job["status"] in TERMINAL_STATES:
            return ResultOutcome("terminal_job", job_id, attempt_id)
        active = _active_attempt(connection, str(attempt["command_id"]))
        if attempt["state"] != "active" or active is None or active["id"] != attempt_id:
            return ResultOutcome("stale_attempt", job_id, attempt_id)

        connection.execute(
            "UPDATE attempts SET state='failed', failure_class=?, settled_at=?,"
            " updated_at=? WHERE id=?",
            (error_class, moment, moment, attempt_id),
        )
        connection.execute(
            "UPDATE execution_commands SET state='failed', settled_at=?,"
            " settle_reason='permanent_failure', updated_at=? WHERE id=?",
            (moment, moment, attempt["command_id"]),
        )
        connection.execute(
            "UPDATE jobs SET status='failed', error_json=?, reconcile_after=NULL,"
            " updated_at=? WHERE id=?",
            (error_json, moment, job_id),
        )
        connection.execute(
            "UPDATE outbox SET status=?, sent_at=COALESCE(sent_at, ?), last_error=?"
            " WHERE command_id=? AND status IN (?, ?)",
            (
                store.OUTBOX_DONE,
                moment,
                error_class,
                attempt["command_id"],
                store.OUTBOX_PENDING,
                store.OUTBOX_PROCESSING,
            ),
        )
        return ResultOutcome("failed", job_id, attempt_id, wrote=True)

    return database._write(work)


def settle_command_for_job_terminal(
    connection: sqlite3.Connection,
    job_id: str,
    job_status: str,
    *,
    moment: str,
    attempt_state: str | None = None,
) -> int:
    """Settle the Job's command in the SAME transaction as a terminal Job write.

    Invariant (schema-design section 4.3): no Job may be terminal while its
    command is still ``pending``/``sent``. This helper is called from inside the
    existing terminal write transactions (``Database.set_status``,
    ``Database.cancel_job``) and from the result commit, so the two writes are
    atomic by construction. A Job with no command row (a legacy facade Job) is
    left alone - that is the "no data migration" boundary, not a violation.

    It never overwrites an already-terminal command state and never touches the
    Job row itself. Returns the number of rows changed.
    """
    state = COMMAND_STATE_FOR_JOB_STATUS.get(job_status)
    if state is None:
        raise store.InvalidInputError(f"not a terminal job status: {job_status!r}")
    cursor = connection.execute(
        "UPDATE execution_commands SET state=?, settled_at=?, settle_reason=?, updated_at=?"
        " WHERE job_id=? AND state NOT IN ('satisfied','failed','cancelled','exhausted')",
        (state, moment, f"job_{job_status}", moment, job_id),
    )
    if attempt_state is not None:
        connection.execute(
            "UPDATE attempts SET state=?, settled_at=?, updated_at=?"
            " WHERE job_id=? AND state='active'",
            (attempt_state, moment, moment, job_id),
        )
    return int(cursor.rowcount)


def require_committed_artifact_for_completion(
    connection: sqlite3.Connection, job_id: str
) -> None:
    """Refuse "completed but no artifact" on the generic terminal write path.

    J2-R1-01: ``Database.set_status(..., 'completed')`` is a *generic* status
    write that knows nothing about results. For a Job with an
    ``execution_commands`` row, ``completed`` is only reachable through
    :func:`submit_result`, which writes the committed ``result_artifacts`` row
    and the Job's ``result_locator_json``/``result_sha256``/``status='completed'``
    in ONE transaction (protocol-v1 section 8). Any other path that would mark
    such a Job ``completed`` is refused here, inside the caller's write
    transaction, so nothing is written and the command is not settled.

    A legacy facade Job (no command row) is left alone: it has no artifact-backed
    completion contract, and its existing behaviour must not change.
    """
    command = connection.execute(
        "SELECT 1 FROM execution_commands WHERE job_id=?", (job_id,)
    ).fetchone()
    if command is None:
        return  # legacy facade Job: unchanged
    committed = connection.execute(
        "SELECT 1 FROM result_artifacts WHERE job_id=? AND state='committed'",
        (job_id,),
    ).fetchone()
    job = connection.execute(
        "SELECT result_locator_json, result_sha256 FROM jobs WHERE id=?", (job_id,)
    ).fetchone()
    locator = job["result_locator_json"] if job is not None else None
    digest = job["result_sha256"] if job is not None else None
    if committed is None or not locator or not digest:
        raise CompletedWithoutArtifactError(
            "job has an execution command but no committed artifact; "
            "completed is only reachable through the result commit"
        )


def settle_exhausted(
    database: store.Database,
    *,
    command_id: str,
    retryable: bool = False,
    now: str | None = None,
) -> ResultOutcome:
    """Delivery-exhaustion settlement (protocol-v1 section 9).

    Precondition, enforced here rather than trusted: this only rewrites a
    **non-terminal** Job. If the Job is already ``completed``/``failed``/
    ``cancelled`` (or the command is already terminal) the Job is *not* written:
    the command is settled to a terminal state if needed and the call reports
    ``already_terminal``. ``completed`` can therefore never be overwritten with
    ``failed`` by an exhaustion report, and no attempt is ever created here
    (this is a terminal write, not a retry/lease scheduler).
    """
    _require_text(command_id, "command_id")
    moment = now or store.utc_now_iso()
    error_json = canonical_json(
        {
            "code": "upstream_failed",
            "message": "delivery attempts exhausted",
            "retryable": bool(retryable),
        }
    )

    def work(connection: sqlite3.Connection) -> ResultOutcome:
        command = get_command(connection, command_id)
        if command is None:
            raise store.JobNotFoundError(f"unknown command {command_id!r}")
        job_id = str(command["job_id"])
        job = store.Database._job_row_or_none(connection, job_id)
        if job is None:  # pragma: no cover - FK makes this unreachable
            raise store.JobNotFoundError(f"unknown job {job_id!r}")
        if str(command["state"]) in COMMAND_TERMINAL_STATES:
            return ResultOutcome("already_terminal", job_id, None, wrote=False)
        if job["status"] in TERMINAL_STATES:
            # Job already terminal: never overwrite it; only make sure the
            # command itself is settled (it always is, by the terminal-write
            # invariant - this is the defensive half of the same rule).
            connection.execute(
                "UPDATE execution_commands SET state='exhausted', settled_at=?,"
                " settle_reason='exhaustion_after_terminal_job', updated_at=?"
                " WHERE id=? AND state NOT IN ('satisfied','failed','cancelled','exhausted')",
                (moment, moment, command_id),
            )
            return ResultOutcome("already_terminal", job_id, None, wrote=False)

        connection.execute(
            "UPDATE execution_commands SET state='exhausted', settled_at=?,"
            " settle_reason='delivery_exhausted', updated_at=? WHERE id=?",
            (moment, moment, command_id),
        )
        connection.execute(
            "UPDATE jobs SET status='failed', error_json=?, reconcile_after=NULL,"
            " updated_at=? WHERE id=?",
            (error_json, moment, job_id),
        )
        connection.execute(
            "UPDATE attempts SET state='failed', failure_class='delivery_exhausted',"
            " settled_at=?, updated_at=? WHERE command_id=? AND state='active'",
            (moment, moment, command_id),
        )
        connection.execute(
            "UPDATE outbox SET status=?, sent_at=COALESCE(sent_at, ?), last_error=?"
            " WHERE command_id=? AND status IN (?, ?)",
            (
                store.OUTBOX_DONE,
                moment,
                "delivery_exhausted",
                command_id,
                store.OUTBOX_PENDING,
                store.OUTBOX_PROCESSING,
            ),
        )
        return ResultOutcome("exhausted", job_id, None, wrote=True)

    return database._write(work)


# --------------------------------------------------------------------------- #
# Puback accounting (protocol-v1 section 2 / schema-design section 4.3)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class PublishAckResult:
    """Outcome of the puback accounting transaction.

    ``command_state`` is the command's state *after* the call; ``outbox_done``
    says whether a publish-intent row was retired by it. A duplicate puback for
    an already-``sent`` command is not an error - the broker's ``Nats-Msg-Id``
    dedup window makes it the normal outcome of a retry that actually landed -
    so the call is idempotent and reports ``wrote=False``.
    """

    command_id: str
    job_id: str
    command_state: str
    outbox_done: bool
    wrote: bool


def record_publish_ack(
    database: store.Database,
    *,
    command_id: str,
    outbox_id: str | None = None,
    now: str | None = None,
) -> PublishAckResult:
    """Record a confirmed broker puback: outbox ``done`` + command ``sent``.

    protocol-v1 section 2 fixes the rule this implements: the publisher uses a
    stable ``command_id`` and only records ``sent`` **after** a successful
    puback. schema-design section 4.3 lists the pair - ``outbox.status='done'``
    and command ``pending``→``sent`` - as one row of the state table, so they
    are written in ONE short transaction here. There is therefore no durable
    state in which the publish intent is retired while the command still claims
    to be unpublished, or the reverse.

    Directions are one-way, exactly like :func:`begin_attempt`'s ``pending``→
    ``sent`` backfill and :func:`settle_exhausted`: a command already ``sent``
    is left alone, and a **terminal** command is never moved back to ``sent``
    (a late puback after a cancel/exhaustion must not resurrect it). Retiring
    the outbox row is likewise limited to ``pending``/``processing``.

    This function writes publish **accounting** only. It creates no attempt,
    changes no Job status, and is not a delivery or retry path.
    """
    _require_text(command_id, "command_id")
    if outbox_id is not None:
        _require_text(outbox_id, "outbox_id")
    moment = now or store.utc_now_iso()

    def work(connection: sqlite3.Connection) -> PublishAckResult:
        command = get_command(connection, command_id)
        if command is None:
            raise store.JobNotFoundError(f"unknown command {command_id!r}")
        job_id = str(command["job_id"])
        state = str(command["state"])
        wrote = False
        if state == "pending":
            cursor = connection.execute(
                "UPDATE execution_commands SET state='sent', sent_at=COALESCE(sent_at, ?),"
                " updated_at=? WHERE id=? AND state='pending'",
                (moment, moment, command_id),
            )
            wrote = cursor.rowcount == 1
            state = "sent"
        if outbox_id is not None:
            cursor = connection.execute(
                "UPDATE outbox SET status=?, sent_at=COALESCE(sent_at, ?), last_error=NULL"
                " WHERE id=? AND status IN (?, ?)",
                (
                    store.OUTBOX_DONE,
                    moment,
                    outbox_id,
                    store.OUTBOX_PENDING,
                    store.OUTBOX_PROCESSING,
                ),
            )
        else:
            cursor = connection.execute(
                "UPDATE outbox SET status=?, sent_at=COALESCE(sent_at, ?), last_error=NULL"
                " WHERE command_id=? AND status IN (?, ?)",
                (
                    store.OUTBOX_DONE,
                    moment,
                    command_id,
                    store.OUTBOX_PENDING,
                    store.OUTBOX_PROCESSING,
                ),
            )
        return PublishAckResult(
            command_id=command_id,
            job_id=job_id,
            command_state=state,
            outbox_done=cursor.rowcount == 1,
            wrote=wrote or cursor.rowcount == 1,
        )

    return database._write(work)


def record_worker_observation(
    database: store.Database,
    *,
    worker_id: str,
    incarnation: str,
    phase: str,
    capabilities: Mapping[str, Any] | None = None,
    last_attempt_id: str | None = None,
    error_class: str | None = None,
    gpu_vram_free_bytes: int | None = None,
    gpu_vram_total_bytes: int | None = None,
    accepting_load: bool = True,
    last_activity_at: str | None = None,
    now: str | None = None,
) -> dict[str, Any]:
    """Upsert the single latest-observation row for one Worker.

    This is the storage behind ``POST /internal/v1/worker/status`` only. It is an
    observation: it grants no attempt authorization, renews no broker delivery
    and changes no Job/command/attempt state. ``phase`` is a reported fact;
    ``offline``/``unknown`` are derived at read time from ``last_seen_at`` and
    are never stored. GPU values are NULL when unobserved - never 0.
    """
    _require_text(worker_id, "worker_id")
    _require_text(incarnation, "incarnation")
    if not isinstance(accepting_load, bool):
        raise store.InvalidInputError("accepting_load must be a boolean")
    if phase not in WORKER_PHASES:
        raise store.InvalidInputError(f"unknown worker phase: {phase!r}")
    for field, value in (
        ("gpu_vram_free_bytes", gpu_vram_free_bytes),
        ("gpu_vram_total_bytes", gpu_vram_total_bytes),
    ):
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise store.InvalidInputError(f"{field} must be a non-negative integer or NULL")
    moment = now or store.utc_now_iso()
    capabilities_json = canonical_json(dict(capabilities or {}))

    def work(connection: sqlite3.Connection) -> dict[str, Any]:
        row = _row(connection, "SELECT * FROM worker_observations WHERE worker_id=?", (worker_id,))
        if row is None:
            connection.execute(
                "INSERT INTO worker_observations (worker_id, incarnation, phase,"
                " protocol_version, capabilities_json, accepting_load, last_attempt_id, last_seen_at,"
                " last_activity_at, error_class, error_at, gpu_vram_free_bytes,"
                " gpu_vram_total_bytes, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    worker_id,
                    incarnation,
                    phase,
                    PROTOCOL_VERSION,
                    capabilities_json,
                    int(accepting_load),
                    last_attempt_id,
                    moment,
                    last_activity_at,
                    error_class,
                    moment if error_class else None,
                    gpu_vram_free_bytes,
                    gpu_vram_total_bytes,
                    moment,
                ),
            )
        else:
            connection.execute(
                "UPDATE worker_observations SET incarnation=?, phase=?,"
                " capabilities_json=?, accepting_load=?, last_attempt_id=?, last_seen_at=?,"
                " last_activity_at=?, error_class=?, error_at=?,"
                " gpu_vram_free_bytes=?, gpu_vram_total_bytes=?, updated_at=?"
                " WHERE worker_id=?",
                (
                    incarnation,
                    phase,
                    capabilities_json,
                    int(accepting_load),
                    last_attempt_id,
                    moment,
                    last_activity_at,
                    error_class,
                    moment if error_class else None,
                    gpu_vram_free_bytes,
                    gpu_vram_total_bytes,
                    moment,
                    worker_id,
                ),
            )
        return _row(connection, "SELECT * FROM worker_observations WHERE worker_id=?", (worker_id,)) or {}

    return database._write(work)


def get_worker_observation(
    connection: sqlite3.Connection, worker_id: str
) -> dict[str, Any] | None:
    return _row(connection, "SELECT * FROM worker_observations WHERE worker_id=?", (worker_id,))
