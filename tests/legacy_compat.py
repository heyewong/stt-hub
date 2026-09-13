"""Legacy-compatibility provisioning helpers (J5 isolation, not production code).

The J5 atomic cutover moved every public create path onto the new execution
plane: a created Job has an ``execution_commands`` row and one ``kind='command'``
publish intent, and it is completed by the Worker harness (``/internal/v1``),
never by the legacy Nyralei dispatcher/reconciler.

A number of M1 tests exercise the legacy facade path **on purpose** - the
dispatcher's submit/reconcile choreography, the retention/reconcile restart
scenario, the artifact routing over a normalized upstream result. Those tests are
kept (they are the regression net for the short-term rollback asset), but they
may no longer reach their subject through the public create route, because that
route now belongs to the new plane. This module is the one place that makes the
provisioning step explicit:

``downgrade_to_legacy_submit`` rewrites a freshly created Job into the exact
pre-cutover *legacy* shape - one ``kind='submit'`` outbox row whose payload names
the stored relative input path, and no execution-plane rows - so the legacy
dispatcher has something real to consume.

It is deliberately loud about what it is: the helper's docstring, the assertion
that the Job *did* have a command row before the downgrade, and the tests that
call it are the "explicitly isolated compatibility positioning" the J5 brief
requires. Nothing in ``src/`` imports this module; it exists only under
``tests/``.
"""

from __future__ import annotations

import json
from typing import Any

__all__ = ["downgrade_to_legacy_submit", "legacy_submit_payload"]


def legacy_submit_payload(job: dict[str, Any]) -> str:
    """The pre-cutover ``kind='submit'`` payload for a stored Job row.

    Mirrors what ``server/intake.py`` wrote before J5: the job id, the source
    block carrying the relative input path, and the business options the
    dispatcher forwards. Only the relative path is used - never an absolute
    path, a URL or a credential.
    """
    locator: dict[str, Any] = {}
    raw = job.get("source_locator_json")
    if isinstance(raw, str) and raw:
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            parsed = None
        if isinstance(parsed, dict):
            locator = parsed
    source: dict[str, Any] = {"type": job.get("source_type") or "upload"}
    rel_path = locator.get("rel_path")
    if isinstance(rel_path, str) and rel_path:
        source["rel_path"] = rel_path
    if isinstance(locator.get("bucket"), str):
        source["bucket"] = locator.get("bucket")
        source["key"] = locator.get("key")
        source["version_id"] = locator.get("version_id")
    payload: dict[str, Any] = {
        "job_id": job.get("id"),
        "kind": "submit",
        "source": source,
        "model": job.get("model"),
        "language": job.get("language"),
        "diarize": bool(job.get("diarize")),
        "min_speakers": job.get("min_speakers"),
        "max_speakers": job.get("max_speakers"),
    }
    if isinstance(job.get("size_bytes"), int):
        payload["size_bytes"] = job.get("size_bytes")
    if isinstance(job.get("input_sha256"), str):
        payload["sha256"] = job.get("input_sha256")
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def downgrade_to_legacy_submit(database: Any, job_id: str) -> None:
    """Rewrite a new-plane Job into the legacy ``kind='submit'`` shape.

    One transaction: delete the Job's ``execution_commands`` row (it must exist -
    the Job must have come from the J5 public create path) and rewrite its outbox
    row into the legacy submit intent. The Job row itself is untouched: its id,
    status, source locator and options are exactly what the public API created, so
    the legacy path is exercised against the same durable Job.

    Calling it twice for the same Job is a no-op *only* when the row is already in
    the legacy shape (an idempotent replay returns an existing Job without writing
    anything); any other state is a refusal, not a silently accepted downgrade.
    """
    def work(connection: Any) -> None:
        command = connection.execute(
            "SELECT id FROM execution_commands WHERE job_id=?", (job_id,)
        ).fetchone()
        job = connection.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        assert job is not None, "unknown job"
        if command is None:
            outbox = connection.execute(
                "SELECT kind FROM outbox WHERE job_id=?", (job_id,)
            ).fetchone()
            assert outbox is not None and outbox["kind"] == "submit", (
                "downgrade_to_legacy_submit found no execution command and no "
                "legacy submit intent: this Job is in neither plane"
            )
            return
        job_row = dict(job)
        connection.execute("DELETE FROM execution_commands WHERE job_id=?", (job_id,))
        connection.execute(
            "UPDATE outbox SET kind='submit', command_id=NULL, payload_json=?"
            " WHERE job_id=?",
            (legacy_submit_payload(job_row), job_id),
        )

    database._write(work)
