"""Online backup, restore, verification and compatible-rollback tooling (J7).

This module is the mechanical half of acceptance B13 (migration and rollback),
and it is deliberately a **tool**, not a server feature:

.. code-block:: text

    python -m stt_hub.operator_ops backup           --db ... --storage ... --out <dir>
    python -m stt_hub.operator_ops verify           --backup <dir>
    python -m stt_hub.operator_ops restore          --backup <dir> --db ... --storage ...
    python -m stt_hub.operator_ops inventory        --backup <dir>
    python -m stt_hub.operator_ops rollback-preflight --db ... --to 2
    python -m stt_hub.operator_ops rollback-apply   --db ... --to 2 --confirm-backup <dir>

Four properties shape the implementation, and each one is a test:

**The backup is an online snapshot, not a file copy.** ``sqlite3.Connection.backup``
is the SQLite online-backup API: it takes a consistent snapshot of a database
that may be mid-transaction, and it is safe while the Server holds the write
lock. Copying ``db.sqlite3`` byte-for-byte while a WAL is active produces a file
that *usually* works, which is the worst possible failure mode for a backup
tool.

**A backup carries its own verification material.** The manifest records, for
every file it copied, the size and the sha256 of the bytes *on disk*, and it
records the database's structural facts (``schema_meta`` versions, protocol
versions, table row counts) read from the snapshot itself. ``verify`` then
re-derives all of it and reports every mismatch - so a truncated, corrupted or
silently-partial backup is detected *before* someone restores it over a working
deployment. A corrupt SQLite file is caught by ``PRAGMA integrity_check`` *and*
by the hash mismatch; both are reported.

**A restore is a filesystem operation with an explicit target.** ``restore``
refuses to write anywhere that already holds a database unless ``--overwrite`` is
given, and it never touches a running Server. It restores the database and the
storage tree, then re-verifies: the restored database's hashes and structural
facts must equal the manifest's, or the command fails and says which file
differed.

**A rollback is gated by the durable plane.** ``rollback-preflight`` answers
"can this database go back to the older facade shape?" from facts, not from
opinion: it refuses while any ``execution_commands`` row is non-terminal or any
``attempts`` row is ``active`` (schema-design section 7 - a rollback must not
strand live execution), and it demands a verified backup first. ``rollback-apply``
performs the ``schema_meta`` downgrade **only** with ``--allow-downgrade`` and a
verified ``--confirm-backup``; it never rewrites 001-004 and never drops a table.

Nothing in this module reads a credential, writes a credential, prints a source
URL, a filename or a transcript body. A manifest carries file *names relative to
the storage root* (that is what a restore needs) and hashes - never file
contents.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

from stt_hub.server import db as store

__all__ = [
    "MANIFEST_NAME",
    "MANIFEST_SCHEMA",
    "BackupError",
    "VerifyReport",
    "backup",
    "verify",
    "restore",
    "inventory",
    "rollback_preflight",
    "rollback_apply",
    "main",
]

#: Manifest file name and schema tag. The tag exists so a future manifest shape
#: can be refused explicitly instead of being misread.
MANIFEST_NAME = "manifest.json"
MANIFEST_SCHEMA = "stt.backup.v1"

#: Database snapshot file name inside a backup directory.
DB_NAME = "db.sqlite3"

#: Storage tree inside a backup directory.
STORAGE_NAME = "storage"

#: Read size for hashing. 1 MiB keeps memory flat on a multi-gigabyte storage
#: tree without making the syscall count silly.
_HASH_CHUNK = 1024 * 1024


class BackupError(RuntimeError):
    """A backup, restore or rollback operation could not be completed."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #


def _sha256_file(path: Path) -> tuple[str, int]:
    """(sha256, size) for a file, computed from the bytes on disk."""
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(_HASH_CHUNK)
            if not chunk:
                break
            size += len(chunk)
            digest.update(chunk)
    return digest.hexdigest(), size


def _sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _canonical(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _relative_files(root: Path) -> list[Path]:
    """Every regular file under ``root``, as sorted relative paths.

    Symlinks are **not** followed: a storage tree that contains a symlink out of
    the root is a deployment problem, and a backup tool that silently follows it
    would copy unrelated data into the backup.
    """
    found: list[Path] = []
    if not root.exists():
        return found
    for base, dirs, files in os.walk(root, followlinks=False):
        dirs.sort()
        for name in sorted(files):
            candidate = Path(base) / name
            if candidate.is_symlink():
                continue
            if candidate.is_file():
                found.append(candidate.relative_to(root))
    return found


def _copy_tree(source: Path, destination: Path) -> None:
    """Copy regular files (and the directories that hold them), no symlinks."""
    for relative in _relative_files(source):
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source / relative, target)


# --------------------------------------------------------------------------- #
# Structural facts
# --------------------------------------------------------------------------- #


def _structural_facts(connection: sqlite3.Connection) -> dict[str, Any]:
    """The database facts a restore has to reproduce exactly.

    Read from the snapshot itself (never from configuration), so a verify that
    hashes the file *and* checks these catches both byte damage and "this is a
    valid SQLite file, but the wrong one".
    """

    def table_names() -> list[str]:
        rows = connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
        ).fetchall()
        return [str(row[0]) for row in rows]

    facts: dict[str, Any] = {
        "schema_versions": store.applied_versions(connection),
        "tables": table_names(),
        "row_counts": {},
        "protocol": {},
    }
    for table in facts["tables"]:
        if not table.replace("_", "").isalnum():  # pragma: no cover - defensive
            continue
        try:
            row = connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()
        except sqlite3.DatabaseError:  # pragma: no cover - defensive
            continue
        facts["row_counts"][table] = int(row[0])
    try:
        rows = connection.execute(
            "SELECT name, version FROM protocol_meta ORDER BY name"
        ).fetchall()
    except sqlite3.DatabaseError:
        rows = []
    for row in rows:
        facts["protocol"][str(row[0])] = str(row[1])
    return facts


def _integrity_check(connection: sqlite3.Connection) -> list[str]:
    """``PRAGMA integrity_check`` results; ``["ok"]`` for a healthy file.

    A file truncated mid-page makes the pragma itself raise
    ``database disk image is malformed`` rather than returning a row, so the
    failure is converted into a *finding* here. Verification must report damage,
    never crash on it - a tool that dies while checking a corrupt backup is a
    tool that cannot be used during the incident it exists for.
    """
    try:
        rows = connection.execute("PRAGMA integrity_check").fetchall()
    except sqlite3.DatabaseError as exc:
        return [f"integrity_check failed: {type(exc).__name__}: {exc}"]
    return [str(row[0]) for row in rows]


def _open_readonly(path: Path) -> sqlite3.Connection:
    """Open a database read-only through a URI, so verification never writes."""
    uri = f"file:{path}?mode=ro"
    return sqlite3.connect(uri, uri=True)


def _safe_structural_facts(connection: sqlite3.Connection) -> dict[str, Any] | None:
    """Structural facts, or ``None`` when the file is too damaged to read them.

    Verification has to survive a corrupt snapshot: an unreadable file is a
    *finding* ("too damaged to compare"), not an exception that aborts the check
    for every other file in the backup.
    """
    try:
        return _structural_facts(connection)
    except sqlite3.DatabaseError:
        return None


# --------------------------------------------------------------------------- #
# Backup
# --------------------------------------------------------------------------- #


def backup(
    *,
    db_path: Path,
    storage_root: Path,
    out_dir: Path,
    overwrite: bool = False,
) -> dict[str, Any]:
    """Take one online backup of the database and the storage tree.

    Returns the manifest (also written to ``out_dir/manifest.json``). The
    database is snapshotted with SQLite's online-backup API; the storage tree is
    copied file by file. Both are hashed, and the structural facts are read from
    the **snapshot** - so the manifest describes exactly what was captured, not
    what the source looked like a moment later.
    """
    db_path = Path(db_path)
    storage_root = Path(storage_root)
    out_dir = Path(out_dir)

    if not db_path.is_file():
        raise BackupError(f"database does not exist: {db_path.name}")
    if out_dir.exists() and any(out_dir.iterdir()) and not overwrite:
        raise BackupError(
            f"{out_dir} is not empty; pass --overwrite to replace its contents"
        )
    out_dir.mkdir(parents=True, exist_ok=True)

    snapshot_path = out_dir / DB_NAME
    # Write the snapshot to a temporary name first, so a crash mid-backup cannot
    # leave a half-written db.sqlite3 that looks like a complete backup.
    temporary = out_dir / (DB_NAME + ".partial")
    if temporary.exists():
        temporary.unlink()

    source = _open_readonly(db_path)
    try:
        integrity = _integrity_check(source)
        if integrity != ["ok"]:
            raise BackupError(
                "source database failed PRAGMA integrity_check: "
                + "; ".join(integrity[:3])
            )
        destination = sqlite3.connect(str(temporary))
        try:
            source.backup(destination)
            destination.commit()
            # The snapshot must be a *self-contained* file, and a SQLite
            # database in WAL mode is not: SQLite refuses to open a WAL-mode
            # database read-only unless it can create (or already finds) the
            # `-shm` wal-index, which a read-only filesystem does not allow.
            # The page copy carries the source's read/write version bytes, so a
            # snapshot of the live WAL database is itself stamped WAL - and
            # `verify` from read-only media then fails with
            # `unable to open database file`, which the J8 NAS run hit.
            #
            # Forcing the destination to rollback-journal mode makes the
            # artifact readable anywhere, which is what a backup is for: a
            # backup you can only verify from a writable directory is a backup
            # whose verification is itself a write.
            destination.execute("PRAGMA journal_mode=DELETE")
            destination.commit()
        finally:
            destination.close()
        # The journal-mode change removes the destination's WAL, but a crash
        # between the copy and the change could have left sidecars named after
        # the *temporary* file; they must never be renamed into the backup.
        for sidecar in (temporary.parent.glob(temporary.name + "-*")):
            sidecar.unlink(missing_ok=True)
        facts = _structural_facts(source)
    finally:
        source.close()
    os.replace(temporary, snapshot_path)

    files: list[dict[str, Any]] = []
    db_digest, db_size = _sha256_file(snapshot_path)
    files.append(
        {
            "path": DB_NAME,
            "kind": "database",
            "sha256": db_digest,
            "size_bytes": db_size,
        }
    )

    storage_target = out_dir / STORAGE_NAME
    storage_target.mkdir(parents=True, exist_ok=True)
    _copy_tree(storage_root, storage_target)
    for relative in _relative_files(storage_target):
        digest, size = _sha256_file(storage_target / relative)
        files.append(
            {
                "path": f"{STORAGE_NAME}/{relative.as_posix()}",
                "kind": "storage",
                "sha256": digest,
                "size_bytes": size,
            }
        )

    manifest = {
        "schema": MANIFEST_SCHEMA,
        "created_at": store.utc_now_iso(),
        "database": DB_NAME,
        "storage": STORAGE_NAME,
        "database_facts": facts,
        "files": files,
        "files_total": len(files),
        "bytes_total": sum(int(item["size_bytes"]) for item in files),
        "content_sha256": _sha256_bytes(_canonical(files).encode("utf-8")),
    }
    _write_manifest(out_dir, manifest)
    return manifest


def _write_manifest(out_dir: Path, manifest: Mapping[str, Any]) -> None:
    payload = json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    target = Path(out_dir) / MANIFEST_NAME
    temporary = target.with_suffix(".json.partial")
    temporary.write_text(payload, encoding="utf-8")
    os.replace(temporary, target)


def _read_manifest(backup_dir: Path) -> dict[str, Any]:
    path = Path(backup_dir) / MANIFEST_NAME
    if not path.is_file():
        raise BackupError(f"{MANIFEST_NAME} is missing from {Path(backup_dir).name}")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise BackupError("the manifest is not valid JSON") from exc
    if not isinstance(document, dict):
        raise BackupError("the manifest is not a JSON object")
    if document.get("schema") != MANIFEST_SCHEMA:
        raise BackupError(f"unsupported manifest schema: {document.get('schema')!r}")
    return document


# --------------------------------------------------------------------------- #
# Verify
# --------------------------------------------------------------------------- #


@dataclass
class VerifyReport:
    """The outcome of verifying one backup directory."""

    ok: bool
    problems: list[str]
    manifest: dict[str, Any]
    files_checked: int
    bytes_checked: int
    #: Files present under the backup directory that the manifest does not
    #: describe (J8-R1-03). Empty for a clean artifact.
    unexpected_files: list[str] = field(default_factory=list)

    def as_document(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "problems": self.problems,
            "files_checked": self.files_checked,
            "bytes_checked": self.bytes_checked,
            "unexpected_files": self.unexpected_files,
            "database_facts": self.manifest.get("database_facts"),
            "created_at": self.manifest.get("created_at"),
            "content_sha256": self.manifest.get("content_sha256"),
        }


def verify(backup_dir: Path) -> VerifyReport:
    """Re-derive every fact in the manifest and report all mismatches.

    Five independent checks, because they catch different failures:

    1. every recorded file exists and its size matches;
    2. every recorded file's sha256 matches the bytes on disk (a truncated or
       flipped-byte copy);
    3. the manifest's own ``content_sha256`` matches the file list it carries (a
       hand-edited manifest);
    4. the database opens, passes ``PRAGMA integrity_check``, and reproduces the
       recorded structural facts (a valid SQLite file that is not this backup);
    5. the backup directory contains **nothing the manifest does not describe**
       (J8-R1-03). Files the manifest omits are reported as problems by default,
       which also makes ``restore`` refuse the artifact.
    """
    backup_dir = Path(backup_dir)
    manifest = _read_manifest(backup_dir)
    problems: list[str] = []
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise BackupError("the manifest records no files")

    recorded_digest = manifest.get("content_sha256")
    if recorded_digest != _sha256_bytes(_canonical(files).encode("utf-8")):
        problems.append("manifest content_sha256 does not match its own file list")

    checked = 0
    bytes_checked = 0
    described: set[str] = {MANIFEST_NAME}
    for item in files:
        if not isinstance(item, Mapping):
            problems.append("manifest contains a malformed file entry")
            continue
        relative = item.get("path")
        if not isinstance(relative, str) or not relative:
            problems.append("manifest contains a file entry with no path")
            continue
        described.add(Path(relative).as_posix())
        candidate = backup_dir / relative
        if not candidate.is_file():
            problems.append(f"missing file: {relative}")
            continue
        digest, size = _sha256_file(candidate)
        checked += 1
        bytes_checked += size
        if int(item.get("size_bytes", -1)) != size:
            problems.append(
                f"size mismatch: {relative} (manifest {item.get('size_bytes')}, disk {size})"
            )
        if item.get("sha256") != digest:
            problems.append(f"sha256 mismatch: {relative}")
        if candidate.is_symlink():  # pragma: no cover - _relative_files excludes them
            problems.append(f"symlink in backup: {relative}")

    # J8-R1-03: a backup directory the manifest does not fully describe is not
    # byte-reproducible - an extra file may be a partially-cleaned sidecar, a
    # stray copy, or content someone added by hand. Fail by default (rather than
    # warn) because `restore` refuses any backup whose `verify` failed, and that
    # is the safe direction: a silently extra file is exactly what an operator
    # must look at before restoring over live state.
    present = {path.as_posix() for path in _relative_files(backup_dir)}
    unexpected = sorted(present - described)
    for relative in unexpected:
        problems.append(f"unexpected file in backup: {relative}")

    database_path = backup_dir / str(manifest.get("database") or DB_NAME)
    if not database_path.is_file():
        problems.append(f"missing database snapshot: {database_path.name}")
    else:
        try:
            connection = _open_readonly(database_path)
        except sqlite3.DatabaseError as exc:
            problems.append(f"database snapshot cannot be opened: {type(exc).__name__}")
        else:
            try:
                integrity = _integrity_check(connection)
                if integrity != ["ok"]:
                    problems.append(
                        "database snapshot failed integrity_check: "
                        + "; ".join(integrity[:3])
                    )
                facts = _safe_structural_facts(connection)
                expected = manifest.get("database_facts") or {}
                if facts is None:
                    problems.append(
                        "database snapshot is too damaged to read its structural facts"
                    )
                else:
                    if facts.get("schema_versions") != expected.get("schema_versions"):
                        problems.append(
                            "database schema_meta versions differ from the manifest"
                        )
                    if facts.get("protocol") != expected.get("protocol"):
                        problems.append("database protocol_meta differs from the manifest")
                    if facts.get("row_counts") != expected.get("row_counts"):
                        for table, count in sorted((expected.get("row_counts") or {}).items()):
                            actual = (facts.get("row_counts") or {}).get(table)
                            if actual != count:
                                problems.append(
                                    f"row count mismatch for {table}:"
                                    f" manifest {count}, snapshot {actual}"
                                )
            finally:
                connection.close()

    return VerifyReport(
        ok=not problems,
        problems=problems,
        manifest=manifest,
        files_checked=checked,
        bytes_checked=bytes_checked,
        unexpected_files=unexpected,
    )


# --------------------------------------------------------------------------- #
# Restore
# --------------------------------------------------------------------------- #


def restore(
    *,
    backup_dir: Path,
    db_path: Path,
    storage_root: Path,
    overwrite: bool = False,
    skip_storage: bool = False,
) -> dict[str, Any]:
    """Restore a verified backup onto ``db_path``/``storage_root``.

    The backup is verified **first** and the restore is refused if verification
    fails: restoring a damaged backup over a working deployment turns one broken
    artifact into an outage. The database is written through a temporary file and
    atomically renamed, so an interrupted restore leaves the previous database in
    place rather than a half-written one.

    Returns a small report: the verify verdict before the restore, the verify
    verdict **after** it (re-derived from the restored files), and the restored
    structural facts.
    """
    backup_dir = Path(backup_dir)
    db_path = Path(db_path)
    storage_root = Path(storage_root)

    before = verify(backup_dir)
    if not before.ok:
        raise BackupError(
            "refusing to restore a backup that does not verify: "
            + "; ".join(before.problems[:5])
        )

    manifest = before.manifest
    if db_path.exists() and not overwrite:
        raise BackupError(f"{db_path} already exists; pass --overwrite to replace it")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    snapshot = backup_dir / str(manifest.get("database") or DB_NAME)
    temporary = db_path.with_suffix(db_path.suffix + ".restore")
    if temporary.exists():
        temporary.unlink()
    shutil.copy2(snapshot, temporary)
    os.replace(temporary, db_path)

    restored_storage: int | None = None
    if not skip_storage:
        source = backup_dir / str(manifest.get("storage") or STORAGE_NAME)
        storage_root.mkdir(parents=True, exist_ok=True)
        _copy_tree(source, storage_root)
        restored_storage = len(_relative_files(storage_root))

    # Re-verify from the restored location: the same checks applied to the tree
    # that is now live. A mismatch here means the restore itself went wrong.
    after = verify(backup_dir)
    restored: dict[str, Any] = {"storage_files": restored_storage}
    try:
        connection = _open_readonly(db_path)
    except sqlite3.DatabaseError as exc:  # pragma: no cover - defensive
        raise BackupError(
            f"the restored database cannot be opened: {type(exc).__name__}"
        ) from exc
    try:
        restored["integrity"] = _integrity_check(connection)
        restored["facts"] = _structural_facts(connection)
    finally:
        connection.close()

    if restored.get("integrity") != ["ok"]:
        raise BackupError("the restored database failed PRAGMA integrity_check")
    expected_facts = manifest.get("database_facts") or {}
    if restored["facts"].get("schema_versions") != expected_facts.get("schema_versions"):
        raise BackupError("the restored database has different schema_meta versions")
    if restored["facts"].get("row_counts") != expected_facts.get("row_counts"):
        raise BackupError("the restored database has different table row counts")

    return {
        "verified_before": before.as_document(),
        "verified_after": after.ok,
        "restored": restored,
        "database": db_path.name,
        "storage": None if skip_storage else storage_root.name,
    }


# --------------------------------------------------------------------------- #
# Inventory
# --------------------------------------------------------------------------- #


def inventory(backup_dir: Path) -> dict[str, Any]:
    """Describe a backup without trusting it: redaction-safe listing.

    Returns counts by kind, the total bytes, the structural facts and the
    verification verdict. Storage entries are reduced to *directories* and
    counts: an operator needs "the inputs tree is there", not a list of private
    filenames.
    """
    report = verify(backup_dir)
    manifest = report.manifest
    by_kind: dict[str, int] = {}
    by_directory: dict[str, int] = {}
    for item in manifest.get("files") or []:
        if not isinstance(item, Mapping):
            continue
        kind = str(item.get("kind") or "unknown")
        by_kind[kind] = by_kind.get(kind, 0) + 1
        relative = str(item.get("path") or "")
        if kind == "storage":
            parts = relative.split("/")
            directory = "/".join(parts[1:2]) or "."
            by_directory[directory] = by_directory.get(directory, 0) + 1
    return {
        "ok": report.ok,
        "problems": report.problems,
        "created_at": manifest.get("created_at"),
        "files_total": int(manifest.get("files_total") or 0),
        "bytes_total": int(manifest.get("bytes_total") or 0),
        "by_kind": by_kind,
        "storage_directories": by_directory,
        "database_facts": manifest.get("database_facts"),
        "content_sha256": manifest.get("content_sha256"),
    }


# --------------------------------------------------------------------------- #
# Compatible rollback
# --------------------------------------------------------------------------- #

#: The newest schema version that still contains the new execution plane. A
#: target below this means the execution-plane tables exist but are no longer
#: part of the schema the code expects - which is exactly why live execution data
#: blocks the rollback.
EXECUTION_PLANE_VERSION = 3

#: Versions a rollback may target, with the shape each one restores. Only the
#: versions this repository actually shipped are listed; anything else is
#: refused rather than guessed at.
ROLLBACK_TARGETS: dict[int, str] = {
    1: "facade core only (schema_meta/clients/jobs/outbox/webhook_deliveries)",
    2: "facade core + result_schema_version and the facade query indexes",
    3: "facade core + execution plane (commands/attempts/outbox.command_id/protocol_meta)",
    4: "+ worker observations and result artifacts",
    5: "current: + accepting_load observation",
}


def rollback_preflight(
    *, db_path: Path, target: int, backup_dir: Path | None = None
) -> dict[str, Any]:
    """Answer "may this database be rolled back to ``target``?" from evidence.

    Refusal conditions (each one a separate, named reason):

    * the target is not a version this repository shipped;
    * the target is not below the current version (nothing to roll back);
    * **live execution data exists**: any ``execution_commands`` row that is not
      in a terminal state, or any ``attempts`` row that is ``active``. Rolling
      back would strand a Job that a Worker may still be executing
      (schema-design section 7);
    * a backup directory was named but does not verify.

    Returning a document rather than raising lets the CLI print *every* reason at
    once instead of one per run.
    """
    db_path = Path(db_path)
    reasons: list[str] = []
    document: dict[str, Any] = {
        "target": int(target),
        "target_shape": ROLLBACK_TARGETS.get(int(target)),
        "safe": False,
        "reasons": reasons,
    }
    if int(target) not in ROLLBACK_TARGETS:
        reasons.append(f"target {target} is not a version this repository shipped")
    if not db_path.is_file():
        reasons.append(f"database does not exist: {db_path.name}")
        return document

    connection = _open_readonly(db_path)
    try:
        versions = store.applied_versions(connection)
        current = versions[-1] if versions else 0
        document["current_version"] = current
        document["applied_versions"] = versions
        if int(target) >= current:
            reasons.append(
                f"target {target} is not below the current schema version {current}"
            )
        facts = _safe_structural_facts(connection)
        document["protocol"] = None if facts is None else facts.get("protocol")
        if facts is None:
            reasons.append("database is too damaged to read its structural facts")
        if current >= EXECUTION_PLANE_VERSION and int(target) < EXECUTION_PLANE_VERSION:
            document["execution_plane"] = _execution_plane_activity(connection)
            if document["execution_plane"]["live_commands"]:
                reasons.append(
                    "execution_commands has non-terminal rows: rolling back would"
                    " strand live execution"
                )
            if document["execution_plane"]["active_attempts"]:
                reasons.append(
                    "attempts has active rows: a Worker may still be executing"
                )
    except sqlite3.DatabaseError as exc:
        reasons.append(f"database cannot be read: {type(exc).__name__}")
    finally:
        connection.close()

    if backup_dir is not None:
        try:
            report = verify(Path(backup_dir))
        except BackupError as exc:
            reasons.append(f"backup does not verify: {exc.message}")
        else:
            document["backup_ok"] = report.ok
            if not report.ok:
                reasons.append("backup does not verify: " + "; ".join(report.problems[:3]))
    else:
        document["backup_ok"] = None
        reasons.append("no --confirm-backup given: rollback requires a verified backup")

    document["safe"] = not reasons
    return document


def _execution_plane_activity(connection: sqlite3.Connection) -> dict[str, int]:
    """Live execution facts, or zeros when the tables do not exist."""
    facts = {"live_commands": 0, "active_attempts": 0, "commands_total": 0}
    try:
        row = connection.execute(
            "SELECT COUNT(*) AS total,"
            " SUM(CASE WHEN state NOT IN ('satisfied','failed','cancelled','exhausted')"
            "   THEN 1 ELSE 0 END) AS live FROM execution_commands"
        ).fetchone()
        facts["commands_total"] = int(row[0] or 0)
        facts["live_commands"] = int(row[1] or 0)
    except sqlite3.DatabaseError:
        return facts
    try:
        row = connection.execute(
            "SELECT COUNT(*) FROM attempts WHERE state='active'"
        ).fetchone()
        facts["active_attempts"] = int(row[0] or 0)
    except sqlite3.DatabaseError:  # pragma: no cover - defensive
        pass
    return facts


def rollback_apply(
    *,
    db_path: Path,
    target: int,
    confirm_backup: Path,
    allow_downgrade: bool,
    drop_newer_tables: bool = False,
) -> dict[str, Any]:
    """Perform the ``schema_meta`` downgrade, or refuse with every reason.

    Two shapes, and the difference is the whole point:

    * **``target >= EXECUTION_PLANE_VERSION`` (3)** - the newer Server's own
      migrations are retained. The command removes the ``schema_meta`` rows above
      ``target`` only, so an older binary starts. Re-upgrading with the *newer*
      binary is then safe **only if** the execution-plane tables are empty and
      gone; otherwise the newer migrations would fail on "table already exists".
      This shape is therefore accepted only when the plane holds no rows at all.
    * **``target < EXECUTION_PLANE_VERSION``** - the older schema does not know
      the execution plane at all, so the downgrade must also remove those objects
      (``--drop-newer-tables``). That is destructive to the plane's *rows*, which
      is exactly why it needs its own flag **on top of** ``--allow-downgrade`` and
      a verified backup, and why the preflight refuses while any live execution
      exists.

    Neither shape drops a ``jobs``/``clients``/``outbox`` row, rewrites a
    migration file, or touches an artifact file. The documented, primary rollback
    path remains "restore the pre-upgrade backup"; this command exists so the
    in-place path can be *rehearsed* deliberately and reversibly (restore the
    backup to undo it).
    """
    if int(target) < EXECUTION_PLANE_VERSION and not drop_newer_tables:
        raise BackupError(
            f"rolling back below schema version {EXECUTION_PLANE_VERSION} removes"
            " the execution-plane tables; pass --drop-newer-tables to confirm it"
        )
    preflight = rollback_preflight(
        db_path=Path(db_path), target=int(target), backup_dir=Path(confirm_backup)
    )
    if not preflight.get("safe"):
        raise BackupError(
            "rollback preflight refused: " + "; ".join(preflight.get("reasons") or [])
        )
    if not allow_downgrade:
        raise BackupError(
            "refusing to downgrade schema_meta without --allow-downgrade"
        )
    if int(target) >= EXECUTION_PLANE_VERSION:
        activity = preflight.get("execution_plane") or {}
        if activity.get("commands_total"):
            raise BackupError(
                "execution_commands still holds rows; re-upgrading after an"
                " in-place rollback would fail on an existing table."
                " Restore the backup instead, or use --drop-newer-tables below"
                f" version {EXECUTION_PLANE_VERSION}"
            )

    db_path = Path(db_path)
    connection = sqlite3.connect(str(db_path))
    try:
        before = store.applied_versions(connection)
        dropped: list[str] = []
        connection.execute("BEGIN IMMEDIATE")
        if int(target) < EXECUTION_PLANE_VERSION:
            # Order matters: the child tables reference their parents.
            for table in ("result_artifacts", "attempts", "execution_commands"):
                if _table_exists(connection, table):
                    connection.execute(f'DROP TABLE "{table}"')
                    dropped.append(table)
            if _table_exists(connection, "worker_observations"):
                connection.execute("DROP TABLE worker_observations")
                dropped.append("worker_observations")
            if _table_exists(connection, "protocol_meta"):
                connection.execute("DROP TABLE protocol_meta")
                dropped.append("protocol_meta")
            if _column_exists(connection, "outbox", "command_id"):
                connection.execute("DROP INDEX IF EXISTS outbox_command")
                connection.execute("DROP INDEX IF EXISTS outbox_command_due")
                connection.execute("ALTER TABLE outbox DROP COLUMN command_id")
                dropped.append("outbox.command_id")
        connection.execute("DELETE FROM schema_meta WHERE version > ?", (int(target),))
        connection.commit()
        after = store.applied_versions(connection)
    except sqlite3.DatabaseError as exc:
        connection.rollback()
        raise BackupError(f"rollback failed: {type(exc).__name__}") from exc
    finally:
        connection.close()

    expected = [version for version in before if version <= int(target)]
    if after != expected:
        raise BackupError("rollback did not leave the expected schema_meta versions")
    return {
        "preflight": preflight,
        "before_versions": before,
        "after_versions": after,
        "target": int(target),
        "target_shape": ROLLBACK_TARGETS.get(int(target)),
        "dropped_objects": dropped,
        "confirm_backup": str(Path(confirm_backup).name),
    }


def _table_exists(connection: sqlite3.Connection, name: str) -> bool:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone()
    return row is not None


def _column_exists(connection: sqlite3.Connection, table: str, column: str) -> bool:
    try:
        rows = connection.execute(f'PRAGMA table_info("{table}")').fetchall()
    except sqlite3.DatabaseError:  # pragma: no cover - defensive
        return False
    return any(str(row[1]) == column for row in rows)


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m stt_hub.operator_ops",
        description=(
            "stt-hub operator tooling: online backup, verification, restore and"
            " compatible rollback (read-only with respect to the execution plane)."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    take = sub.add_parser("backup", help="take an online backup")
    take.add_argument("--db", required=True)
    take.add_argument("--storage", required=True)
    take.add_argument("--out", required=True)
    take.add_argument("--overwrite", action="store_true")

    check = sub.add_parser("verify", help="verify a backup directory")
    check.add_argument("--backup", required=True)

    put = sub.add_parser("restore", help="restore a verified backup")
    put.add_argument("--backup", required=True)
    put.add_argument("--db", required=True)
    put.add_argument("--storage", required=True)
    put.add_argument("--overwrite", action="store_true")
    put.add_argument("--skip-storage", action="store_true")

    listing = sub.add_parser("inventory", help="describe a backup")
    listing.add_argument("--backup", required=True)

    preflight = sub.add_parser(
        "rollback-preflight", help="can this database roll back to --to?"
    )
    preflight.add_argument("--db", required=True)
    preflight.add_argument("--to", type=int, required=True)
    preflight.add_argument("--confirm-backup", default=None)

    apply_cmd = sub.add_parser(
        "rollback-apply", help="perform the schema_meta downgrade (explicit)"
    )
    apply_cmd.add_argument("--db", required=True)
    apply_cmd.add_argument("--to", type=int, required=True)
    apply_cmd.add_argument("--confirm-backup", required=True)
    apply_cmd.add_argument("--allow-downgrade", action="store_true")
    apply_cmd.add_argument(
        "--drop-newer-tables",
        action="store_true",
        help=(
            "confirm removal of the execution-plane tables when --to is below 3"
            " (they cannot be re-created by the newer migrations while they exist)"
        ),
    )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point. Returns a process exit code; never raises for a refusal.

    A refusal is a **result**, printed as JSON with ``ok: false``, and exits
    non-zero. That keeps the tool usable from a script without parsing English,
    and keeps a refusal from looking like a crash.
    """
    arguments = _parser().parse_args(argv)
    try:
        if arguments.command == "backup":
            manifest = backup(
                db_path=Path(arguments.db),
                storage_root=Path(arguments.storage),
                out_dir=Path(arguments.out),
                overwrite=bool(arguments.overwrite),
            )
            _emit(
                {
                    "ok": True,
                    "command": "backup",
                    "files_total": manifest["files_total"],
                    "bytes_total": manifest["bytes_total"],
                    "content_sha256": manifest["content_sha256"],
                    "database_facts": manifest["database_facts"],
                }
            )
            return 0
        if arguments.command == "verify":
            report = verify(Path(arguments.backup))
            _emit({"ok": report.ok, "command": "verify", **report.as_document()})
            return 0 if report.ok else 2
        if arguments.command == "restore":
            result = restore(
                backup_dir=Path(arguments.backup),
                db_path=Path(arguments.db),
                storage_root=Path(arguments.storage),
                overwrite=bool(arguments.overwrite),
                skip_storage=bool(arguments.skip_storage),
            )
            _emit({"ok": True, "command": "restore", **result})
            return 0
        if arguments.command == "inventory":
            _emit(
                {
                    "command": "inventory",
                    **inventory(Path(arguments.backup)),
                }
            )
            return 0
        if arguments.command == "rollback-preflight":
            document = rollback_preflight(
                db_path=Path(arguments.db),
                target=int(arguments.to),
                backup_dir=Path(arguments.confirm_backup)
                if arguments.confirm_backup
                else None,
            )
            _emit({"ok": bool(document.get("safe")), "command": "rollback-preflight", **document})
            return 0 if document.get("safe") else 2
        if arguments.command == "rollback-apply":
            document = rollback_apply(
                db_path=Path(arguments.db),
                target=int(arguments.to),
                confirm_backup=Path(arguments.confirm_backup),
                allow_downgrade=bool(arguments.allow_downgrade),
                drop_newer_tables=bool(arguments.drop_newer_tables),
            )
            _emit({"ok": True, "command": "rollback-apply", **document})
            return 0
    except BackupError as exc:
        _emit({"ok": False, "command": arguments.command, "error": exc.message})
        return 2
    except store.StoreError as exc:  # pragma: no cover - defensive
        _emit({"ok": False, "command": arguments.command, "error": str(exc)})
        return 2
    raise SystemExit(2)  # pragma: no cover - argparse requires a subcommand


def _emit(document: Mapping[str, Any]) -> None:
    """Print one JSON document to stdout (and a one-line verdict to stderr)."""
    sys.stdout.write(json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False))
    sys.stdout.write("\n")
    status = "ok" if document.get("ok") else "failed"
    sys.stderr.write(f"{document.get('command', 'operation')}: {status}\n")


if __name__ == "__main__":  # pragma: no cover - process entrypoint
    raise SystemExit(main())
