"""J7 operations layer: backup, restore, verification and compatible rollback.

These tests exercise the real tools in :mod:`stt_hub.operator_ops` over real
SQLite files and real storage trees in ``tmp_path``. Nothing here touches a
deployed service, a NAS or a broker.

The acceptance criteria (B13) that this module proves:

* an **online** backup of a database that a Server is actively writing produces a
  consistent snapshot, and the snapshot verifies;
* a **corrupted or truncated** backup is detected - by the file hash *and* by
  ``PRAGMA integrity_check`` - and a restore of it is refused;
* a restore reproduces the recorded hashes, schema versions, table row counts and
  storage files;
* a **rollback rehearsal** on a database that contains old ``kind='submit'``
  rows, old terminal rows and old non-terminal rows works without destroying any
  of them, and is refused while live execution exists;
* the existing retention guard never deletes an active Job (the J7 retention
  protection), and the storage high-water refusal still returns ``507``.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from stt_hub.cleanup import RetentionCleaner
from stt_hub.operator_ops import (
    MANIFEST_NAME,
    BackupError,
    backup,
    inventory,
    main,
    restore,
    rollback_apply,
    rollback_preflight,
    verify,
)
from stt_hub.server import execution_store as es
from stt_hub.server.db import Database

CLIENT_ID = "client-alpha"


def seeded_db(path: Path) -> Database:
    """A database with one old-plane job, one old submit row and one real file."""
    database = Database(path)
    database.migrate()
    database.ensure_client(CLIENT_ID, "a" * 64)
    database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": "inputs/legacy/audio.bin"}),
        model="legacy-model",
        outbox_kind="submit",
        outbox_payload_json="{}",
        job_id="tr_" + "a" * 32,
        filename="old-audio.bin",
    )
    return database


def write_storage(root: Path) -> None:
    (root / "inputs" / "legacy").mkdir(parents=True, exist_ok=True)
    (root / "inputs" / "legacy" / "audio.bin").write_bytes(b"RIFF" + b"0" * 128)
    (root / "results" / "legacy").mkdir(parents=True, exist_ok=True)
    (root / "results" / "legacy" / "result.json").write_text(
        json.dumps({"text": "placeholder"}), encoding="utf-8"
    )


def test_backup_verify_and_restore_round_trip(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)

    manifest = backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")
    assert manifest["files_total"] >= 3
    assert manifest["database_facts"]["schema_versions"] == [1, 2, 3, 4, 5]
    assert (tmp_path / "b1" / MANIFEST_NAME).is_file()

    report = verify(tmp_path / "b1")
    assert report.ok, report.problems
    assert report.files_checked == manifest["files_total"]
    assert report.bytes_checked == manifest["bytes_total"]

    result = restore(
        backup_dir=tmp_path / "b1",
        db_path=tmp_path / "restored" / "facade.sqlite3",
        storage_root=tmp_path / "restored" / "storage",
    )
    assert result["verified_before"]["ok"] is True
    assert result["verified_after"] is True
    assert result["restored"]["facts"]["row_counts"] == manifest["database_facts"]["row_counts"]
    assert result["restored"]["storage_files"] == 2

    # The restored database is a working facade database with the same rows.
    restored = Database(tmp_path / "restored" / "facade.sqlite3")
    assert restored.get_job("tr_" + "a" * 32) is not None
    assert restored.applied_versions() == [1, 2, 3, 4, 5]


def test_backup_snapshot_is_self_contained_and_verifies_from_read_only_media(
    tmp_path: Path,
) -> None:
    """A snapshot must open without a writable directory.

    The J8 NAS run took a backup, then verified it from a **read-only** bind
    mount - the honest way to treat a backup - and verification failed with
    `integrity_check failed: OperationalError: unable to open database file`.
    The cause is that SQLite's ``backup`` copies the source's read/write version
    bytes, so a snapshot of the live WAL database was itself stamped WAL, and
    SQLite refuses to open a WAL database read-only unless it can create (or
    already finds) the ``-shm`` wal-index.

    Two properties are asserted, and both matter independently: the snapshot is
    a rollback-journal file, and the backup directory contains no ``-wal`` /
    ``-shm`` sidecars that would make the artifact depend on files the manifest
    does not describe.
    """
    import os

    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    database = seeded_db(db_path)
    write_storage(storage)
    assert database.pragmas()["journal_mode"].lower() == "wal"

    out_dir = tmp_path / "b1"
    manifest = backup(db_path=db_path, storage_root=storage, out_dir=out_dir)

    snapshot = out_dir / str(manifest["database"])
    connection = sqlite3.connect(str(snapshot))
    try:
        assert connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "delete"
    finally:
        connection.close()
    sidecars = sorted(
        path.name for path in out_dir.iterdir() if path.name.startswith(snapshot.name + "-")
    )
    assert sidecars == [], f"the snapshot left sidecar files behind: {sidecars}"

    if os.geteuid() == 0:  # pragma: no cover - a root runner ignores directory modes
        pytest.skip("running as root; a read-only directory would not be enforced")

    # Reproduce the read-only media case without a container: make the backup
    # directory non-writable and verify again. On a WAL snapshot this fails.
    out_dir.chmod(0o500)
    try:
        assert verify(out_dir).ok is True, verify(out_dir).problems
    finally:
        out_dir.chmod(0o700)


def test_backup_is_consistent_while_the_database_is_open(tmp_path: Path) -> None:
    """An online backup of an open, WAL-mode database is coherent.

    The point of the online-backup API: the Server holds the file open and the
    snapshot still verifies. A byte copy of a WAL database is the failure mode
    this replaces.
    """
    db_path = tmp_path / "facade.sqlite3"
    database = seeded_db(db_path)
    assert database.pragmas()["journal_mode"].lower() == "wal"

    manifest = backup(
        db_path=db_path, storage_root=tmp_path / "storage", out_dir=tmp_path / "b1"
    )
    report = verify(tmp_path / "b1")
    assert report.ok, report.problems
    assert manifest["database_facts"]["row_counts"]["jobs"] == 1


def test_corrupted_backup_is_detected(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")

    target = tmp_path / "b1" / "storage" / "results" / "legacy" / "result.json"
    target.write_bytes(b"tampered payload")
    report = verify(tmp_path / "b1")
    assert report.ok is False
    assert any("sha256 mismatch" in problem for problem in report.problems)
    assert any("size mismatch" in problem for problem in report.problems)
    with pytest.raises(BackupError, match="does not verify"):
        restore(
            backup_dir=tmp_path / "b1",
            db_path=tmp_path / "restored.sqlite3",
            storage_root=tmp_path / "restored-storage",
        )


def test_truncated_database_backup_is_detected(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")

    snapshot = tmp_path / "b1" / "db.sqlite3"
    payload = snapshot.read_bytes()
    snapshot.write_bytes(payload[: len(payload) // 2])

    report = verify(tmp_path / "b1")
    assert report.ok is False
    assert any("sha256 mismatch: db.sqlite3" in problem for problem in report.problems)
    assert any("integrity_check" in problem for problem in report.problems)


def test_missing_file_in_backup_is_detected(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")
    (tmp_path / "b1" / "storage" / "inputs" / "legacy" / "audio.bin").unlink()
    report = verify(tmp_path / "b1")
    assert report.ok is False
    assert any(problem.startswith("missing file") for problem in report.problems)


def test_hand_edited_manifest_is_detected(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")

    manifest_path = tmp_path / "b1" / MANIFEST_NAME
    document = json.loads(manifest_path.read_text(encoding="utf-8"))
    document["files"][0]["sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(document), encoding="utf-8")

    report = verify(tmp_path / "b1")
    assert report.ok is False
    assert any("content_sha256" in problem for problem in report.problems)


def test_extra_files_in_the_backup_directory_are_detected(tmp_path: Path) -> None:
    """J8-R1-03: the manifest must describe the *whole* directory.

    The independent review planted two files the manifest did not list - one at
    the backup root and one inside ``storage/`` - and the old ``verify`` still
    returned ``ok=True`` with no problems, because it only walked manifest
    entries. An artifact with undescribed bytes is not byte-reproducible, so this
    now fails by default (and therefore blocks ``restore``, which refuses a
    backup that does not verify).
    """
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup_dir = tmp_path / "b1"
    backup(db_path=db_path, storage_root=storage, out_dir=backup_dir)
    assert verify(backup_dir).ok is True

    (backup_dir / "extra-root.bin").write_bytes(b"not-described")
    (backup_dir / "storage" / "inputs" / "extra-input.bin").write_bytes(b"also-not-described")

    report = verify(backup_dir)
    assert report.ok is False
    assert sorted(report.unexpected_files) == [
        "extra-root.bin",
        "storage/inputs/extra-input.bin",
    ]
    assert any(
        problem == "unexpected file in backup: extra-root.bin" for problem in report.problems
    )
    assert any(
        problem == "unexpected file in backup: storage/inputs/extra-input.bin"
        for problem in report.problems
    )
    # The described files are still checked: an extra file does not mask damage.
    assert report.files_checked == len(report.manifest["files"])
    assert report.as_document()["unexpected_files"] == report.unexpected_files

    # And the restore gate follows: a backup with undescribed bytes is refused.
    with pytest.raises(BackupError) as caught:
        restore(
            backup_dir=backup_dir,
            db_path=tmp_path / "restored" / "facade.sqlite3",
            storage_root=tmp_path / "restored" / "storage",
        )
    assert "does not verify" in str(caught.value)


def test_a_clean_backup_reports_no_unexpected_files(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup_dir = tmp_path / "b1"
    manifest = backup(db_path=db_path, storage_root=storage, out_dir=backup_dir)
    report = verify(backup_dir)
    assert report.ok is True, report.problems
    assert report.unexpected_files == []
    assert report.files_checked == manifest["files_total"]


def test_restore_refuses_to_overwrite_without_the_flag(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")
    with pytest.raises(BackupError, match="already exists"):
        restore(
            backup_dir=tmp_path / "b1", db_path=db_path, storage_root=storage
        )


def test_backup_refuses_a_non_empty_output_directory(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    seeded_db(db_path)
    out = tmp_path / "b1"
    out.mkdir()
    (out / "leftover").write_text("x")
    with pytest.raises(BackupError, match="not empty"):
        backup(db_path=db_path, storage_root=tmp_path / "storage", out_dir=out)


def test_inventory_redacts_storage_names(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")
    document = inventory(tmp_path / "b1")
    assert document["ok"] is True
    assert document["by_kind"]["database"] == 1
    assert document["by_kind"]["storage"] == 2
    # Directories and counts only: the private file names are not reproduced.
    assert document["storage_directories"] == {"inputs": 1, "results": 1}
    assert "audio.bin" not in json.dumps(document)


# --------------------------------------------------------------------------- #
# Rollback rehearsal
# --------------------------------------------------------------------------- #


def test_rollback_rehearsal_keeps_every_old_row(tmp_path: Path) -> None:
    """A rollback on a legacy database is reversible and destroys nothing."""
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    # An old *terminal* row and an old *non-terminal* row, exactly as a legacy
    # deployment would have left them.
    connection = sqlite3.connect(db_path)
    try:
        connection.execute(
            "INSERT INTO jobs (id, client_id, source_type, source_locator_json, model,"
            " metadata_json, status, progress, created_at, updated_at,"
            " upstream_request_id, completed_at)"
            " VALUES ('tr_'||?,'client-alpha','upload','{}','m','{}','completed',1.0,"
            " '2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','up-stream-1',"
            " '2026-01-01T00:00:00Z')",
            ("b" * 32,),
        )
        connection.execute(
            "INSERT INTO jobs (id, client_id, source_type, source_locator_json, model,"
            " metadata_json, status, progress, created_at, updated_at,"
            " upstream_request_id)"
            " VALUES ('tr_'||?,'client-alpha','url','{}','m','{}','processing',0.5,"
            " '2026-01-01T00:00:00Z','2026-01-01T00:00:00Z','up-stream-2')",
            ("c" * 32,),
        )
        connection.commit()
        before_jobs = connection.execute(
            "SELECT id, status, progress, upstream_request_id FROM jobs ORDER BY id"
        ).fetchall()
        before_outbox = connection.execute(
            "SELECT id, kind, status FROM outbox ORDER BY id"
        ).fetchall()
    finally:
        connection.close()

    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")
    preflight = rollback_preflight(
        db_path=db_path, target=2, backup_dir=tmp_path / "b1"
    )
    assert preflight["safe"] is True, preflight["reasons"]

    result = rollback_apply(
        db_path=db_path,
        target=2,
        confirm_backup=tmp_path / "b1",
        allow_downgrade=True,
        drop_newer_tables=True,
    )
    assert result["before_versions"] == [1, 2, 3, 4, 5]
    assert result["after_versions"] == [1, 2]
    assert "execution_commands" in result["dropped_objects"]

    # Every old row survives byte-for-byte; no legacy non-terminal Job was
    # migrated, failed or published.
    connection = sqlite3.connect(db_path)
    try:
        after_jobs = connection.execute(
            "SELECT id, status, progress, upstream_request_id FROM jobs ORDER BY id"
        ).fetchall()
        after_outbox = connection.execute(
            "SELECT id, kind, status FROM outbox ORDER BY id"
        ).fetchall()
    finally:
        connection.close()
    assert after_jobs == before_jobs
    assert after_outbox == before_outbox

    # The downgrade is reversible: the newer migrations re-apply cleanly.
    reopened = Database(db_path)
    assert reopened.applied_versions() == [1, 2, 3, 4, 5]
    assert reopened.get_job("tr_" + "c" * 32)["status"] == "processing"


def test_rollback_preflight_refuses_live_execution(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    seeded_db(db_path)
    database = Database(db_path)
    # A pending command: a Worker may still be about to execute it.
    es.accept_command(
        database,
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json="{}",
        model="m",
        outbox_payload_json="{}",
    )
    document = rollback_preflight(db_path=db_path, target=2, backup_dir=None)
    assert document["safe"] is False
    assert any("live execution" in reason for reason in document["reasons"])
    with pytest.raises(BackupError, match="preflight refused"):
        rollback_apply(
            db_path=db_path,
            target=2,
            confirm_backup=tmp_path / "missing-backup",
            allow_downgrade=True,
            drop_newer_tables=True,
        )


def test_rollback_preflight_requires_a_verified_backup(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    seeded_db(db_path)
    no_backup = rollback_preflight(db_path=db_path, target=2, backup_dir=None)
    assert no_backup["safe"] is False
    assert any("verified backup" in reason for reason in no_backup["reasons"])

    broken = tmp_path / "broken-backup"
    broken.mkdir()
    (broken / MANIFEST_NAME).write_text("{not json", encoding="utf-8")
    unreadable = rollback_preflight(db_path=db_path, target=2, backup_dir=broken)
    assert unreadable["safe"] is False
    assert any("backup does not verify" in reason for reason in unreadable["reasons"])


def test_rollback_preflight_refuses_a_target_that_does_not_exist(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    db_path.write_bytes(b"")
    document = rollback_preflight(db_path=db_path, target=99, backup_dir=None)
    assert document["safe"] is False
    assert any("not a version this repository shipped" in reason for reason in document["reasons"])


def test_rollback_apply_requires_the_explicit_downgrade_flag(tmp_path: Path) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")
    with pytest.raises(BackupError, match="allow-downgrade"):
        rollback_apply(
            db_path=db_path,
            target=2,
            confirm_backup=tmp_path / "b1",
            allow_downgrade=False,
            drop_newer_tables=True,
        )


def test_rollback_keeps_new_plane_tables_above_version_three(tmp_path: Path) -> None:
    """The non-destructive shape: plane tables stay, schema_meta is trimmed."""
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    backup(db_path=db_path, storage_root=storage, out_dir=tmp_path / "b1")
    result = rollback_apply(
        db_path=db_path,
        target=3,
        confirm_backup=tmp_path / "b1",
        allow_downgrade=True,
        drop_newer_tables=False,
    )
    assert result["after_versions"] == [1, 2, 3]
    assert result["dropped_objects"] == []
    connection = sqlite3.connect(db_path)
    try:
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
    finally:
        connection.close()
    assert "execution_commands" in tables
    assert "worker_observations" in tables


# --------------------------------------------------------------------------- #
# CLI surface
# --------------------------------------------------------------------------- #


def test_cli_backup_verify_inventory_and_refusal(tmp_path: Path, capsys: Any) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    out = tmp_path / "b1"

    assert (
        main(
            [
                "backup",
                "--db",
                str(db_path),
                "--storage",
                str(storage),
                "--out",
                str(out),
            ]
        )
        == 0
    )
    assert main(["verify", "--backup", str(out)]) == 0
    assert main(["inventory", "--backup", str(out)]) == 0

    (out / "storage" / "results" / "legacy" / "result.json").write_bytes(b"x")
    # The refusal is machine-readable: ``ok: false`` plus named problems.
    capsys.readouterr()
    assert main(["verify", "--backup", str(out)]) == 2
    captured = capsys.readouterr().out
    payload = json.loads(captured[captured.index("{") :])
    assert payload["ok"] is False
    assert payload["problems"]


def test_cli_rollback_preflight_is_machine_readable(tmp_path: Path, capsys: Any) -> None:
    db_path = tmp_path / "facade.sqlite3"
    storage = tmp_path / "storage"
    seeded_db(db_path)
    write_storage(storage)
    out = tmp_path / "b1"
    assert main(["backup", "--db", str(db_path), "--storage", str(storage), "--out", str(out)]) == 0
    capsys.readouterr()
    assert (
        main(
            [
                "rollback-preflight",
                "--db",
                str(db_path),
                "--to",
                "2",
                "--confirm-backup",
                str(out),
            ]
        )
        == 0
    )
    captured = capsys.readouterr().out
    payload = json.loads(captured[captured.index("{") :])
    assert payload["ok"] is True
    assert payload["target_shape"]


# --------------------------------------------------------------------------- #
# Retention protection and capacity (J7 re-assertion of B12/B13)
# --------------------------------------------------------------------------- #


def _retention_settings(tmp_path: Path, **overrides: Any) -> Any:
    from stt_hub.config import Settings

    values: dict[str, Any] = {
        "client_token": "placeholder",
        "client_id": CLIENT_ID,
        "db_path": str(tmp_path / "facade.sqlite3"),
        "storage_root": str(tmp_path / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
        "input_retention_days": 1,
        "result_retention_days": 1,
        "nats_publisher_enabled": False,
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


def test_active_job_files_are_never_reclaimed(tmp_path: Path) -> None:
    """The J7 retention guard: an active Job's input survives every pass."""
    settings = _retention_settings(tmp_path)
    database = Database(settings.db_path)
    database.migrate()
    database.ensure_client(CLIENT_ID, "a" * 64)
    active = "tr_" + "1" * 32
    database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": f"inputs/{active}/audio.bin"}),
        model="m",
        outbox_kind="command",
        outbox_payload_json="{}",
        job_id=active,
        created_at="2020-01-01T00:00:00Z",
    )
    input_path = settings.storage_dir / "inputs" / active / "audio.bin"
    input_path.parent.mkdir(parents=True, exist_ok=True)
    input_path.write_bytes(b"RIFF" + b"0" * 32)

    cleaner = RetentionCleaner(database=database, settings=settings)
    outcome = cleaner.run_once()
    # The store's candidate query returns terminal jobs only, so an active job is
    # not even examined - and the cleaner's own second guard refuses it if it
    # ever is. Both layers are asserted, because the second one is the structural
    # "active is never deleted" guarantee rather than a property of the WHERE
    # clause.
    assert outcome.jobs_examined == 0
    guard = cleaner._consider(
        {"id": active, "status": "processing", "completed_at": "2020-01-01T00:00:00Z"},
        9_000_000_000.0,
        outcome,
    )
    assert guard is None
    assert outcome.jobs_skipped_active >= 1
    assert outcome.jobs_reclaimed == 0
    assert input_path.is_file()

    # And a terminal Job outside retention *is* reclaimed, so the guard is not
    # simply "never delete anything".
    done = "tr_" + "2" * 32
    database.create_job(
        client_id=CLIENT_ID,
        source_type="upload",
        source_locator_json=json.dumps({"rel_path": f"inputs/{done}/audio.bin"}),
        model="m",
        outbox_kind="submit",
        outbox_payload_json="{}",
        job_id=done,
        created_at="2020-01-01T00:00:00Z",
    )
    connection = sqlite3.connect(settings.db_path)
    try:
        connection.execute(
            "UPDATE jobs SET status='completed', completed_at='2020-01-02T00:00:00Z'"
            " WHERE id=?",
            (done,),
        )
        # A terminal Job has no pending dispatch work (the store retires the
        # outbox row in the same transaction as the terminal write); this raw
        # fixture therefore has to reproduce that fact too, or the cleaner's
        # "something may still act on this Job" guard - correctly - skips it.
        connection.execute(
            "UPDATE outbox SET status='done' WHERE job_id=?", (done,)
        )
        connection.commit()
    finally:
        connection.close()
    old_path = settings.storage_dir / "inputs" / done / "audio.bin"
    old_path.parent.mkdir(parents=True, exist_ok=True)
    old_path.write_bytes(b"RIFF" + b"0" * 32)
    outcome = cleaner.run_once()
    assert outcome.jobs_reclaimed >= 1
    assert not old_path.exists()
    assert input_path.is_file()


def test_storage_high_water_still_returns_507(tmp_path: Path) -> None:
    """The J7 change did not disturb the disk-full refusal (B12)."""
    from starlette.testclient import TestClient

    from stt_hub.server.app import create_app

    settings = _retention_settings(tmp_path, storage_high_water_bytes=1)
    settings.storage_dir.mkdir(parents=True, exist_ok=True)
    (settings.storage_dir / "filler.bin").write_bytes(b"x" * 4096)
    client = TestClient(create_app(settings), raise_server_exceptions=False)
    response = client.post(
        "/v1/transcriptions",
        headers={"Authorization": "Bearer placeholder"},
        files={"file": ("x.wav", b"RIFF" + b"0" * 64, "audio/wav")},
    )
    assert response.status_code == 507
    assert response.json()["error"]["code"] == "storage_full"
