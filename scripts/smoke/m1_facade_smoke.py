#!/usr/bin/env python
"""M1 facade acceptance smoke: the Core scenario script and the fault injection.

This is the WP10 harness. It runs the two scenarios in
``docs/m1/acceptance-matrix.md`` ("Core 场景脚本") end to end, in one process,
against **an in-process fake Nyralei HTTP server on loopback**. Nothing here
touches a real upstream, a deployed host, SSH or the network beyond
``127.0.0.1``: ``AGENTS.md`` forbids all four and this script is the artefact a
reviewer runs to check the Core gate, so it must be safe to run anywhere.

Scenario A - the Core scenario script, in the order the matrix fixes::

    upload + Idempotency-Key
      -> 202 queued Job
      -> dispatcher submit
      -> fake upstream accepted/processing/completed
      -> canonical JSON/TXT/SRT
      -> restart the facade (same SQLite file, same storage root)
      -> replay the same request -> same Job, same artifacts (identical hashes)

Scenario B - the uncertainty fault injection the matrix names next::

    upstream accepts the POST and then drops the connection
      -> facade enters `reconciling`
      -> queries result, then status (never status before result)
      -> never sends a second POST
      -> after the uncertainty TTL: `failed` with retryable=true

Output rule (A15, and the evidence contract): this script prints a **sanitized
summary only**. It never prints a token, a full URL, audio bytes, transcript
text or an absolute path. Job ids appear masked, artifact content is reduced to
SHA-256 digests, and the upstream base URL is reduced to its scheme. Grep the
output for ``http://`` and the only hit is the loopback host it bound.

Exit codes: ``0`` when both scenarios pass, ``1`` when a scenario fails (the
failing stage is named on stderr), ``2`` on an unexpected harness error.

Usage::

    .venv/bin/python scripts/smoke/m1_facade_smoke.py            # both scenarios
    .venv/bin/python scripts/smoke/m1_facade_smoke.py --scenario core
    .venv/bin/python scripts/smoke/m1_facade_smoke.py --scenario uncertainty
    .venv/bin/python scripts/smoke/m1_facade_smoke.py --json     # machine readable
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

# The repository root, so ``src`` and the packaged fake upstream import without
# an install. ``tests/`` is on the path so ``fakes.fake_nyralei`` resolves the
# same way it does inside the pytest suite: the fake is a *test* asset and this
# script reuses it deliberately rather than keeping a second, drifting copy.
REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "src"))
sys.path.insert(0, str(REPO_ROOT / "tests"))

from fakes.fake_nyralei import FakeNyralei, phase  # noqa: E402

from stt_hub.config import Settings  # noqa: E402
from stt_hub.nyralei_client import NyraleiClient  # noqa: E402
from stt_hub.server.app import create_app  # noqa: E402

# --------------------------------------------------------------------------- #
# Placeholders. Every literal below is invented: no real token, host or audio.
# --------------------------------------------------------------------------- #

CLIENT_ID = "smoke-client"
CLIENT_TOKEN = "placeholder-smoke-client-token"
UPSTREAM_TOKEN = "placeholder-smoke-upstream-token"
IDEMPOTENCY_KEY = "smoke-key-0001"
MODEL = "whisperx-large-v3"

#: Four zero bytes. Never real audio: A15 forbids recording material anywhere,
#: including in a smoke run whose output is pasted into evidence.
AUDIO_BYTES = b"\x00\x00\x00\x00"

UPLOAD_PATH = "/v1/transcriptions"


class StageFailure(RuntimeError):
    """One named stage of one scenario failed. Carries the stage name."""

    def __init__(self, scenario: str, stage: str, detail: str) -> None:
        super().__init__(f"[{scenario}] {stage}: {detail}")
        self.scenario = scenario
        self.stage = stage
        self.detail = detail


def _check(scenario: str, stage: str, condition: Any, detail: str) -> None:
    """Assert one stage condition, raising :class:`StageFailure` with its name."""
    if not condition:
        raise StageFailure(scenario, stage, detail)


# --------------------------------------------------------------------------- #
# Sanitized formatting helpers
# --------------------------------------------------------------------------- #


def mask_id(value: Any) -> str:
    """Reduce an opaque identifier to a stable, non-reversible fragment.

    A job id or an upstream request id is not itself a secret, but the evidence
    contract asks for masked ids and the mask makes it impossible to paste a
    run's output back into a system as a live identifier.
    """
    if not isinstance(value, str) or not value:
        return "<none>"
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:8]
    return f"<id:{value[-4:]}:{digest}>"


def mask_url(raw: Any) -> str:
    """Reduce a URL to its scheme plus a digest. Never the host or the path."""
    if not isinstance(raw, str) or not raw:
        return "<none>"
    scheme = raw.split("://", 1)[0] if "://" in raw else "<no-scheme>"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    return f"{scheme}://<redacted:{digest}>"


def digest_of(payload: bytes) -> str:
    """SHA-256 of a body, printed instead of the body itself."""
    return hashlib.sha256(payload).hexdigest()[:16]


# --------------------------------------------------------------------------- #
# Harness: isolated SQLite + storage, in-process fake upstream, real HTTP
# --------------------------------------------------------------------------- #


class Harness:
    """One isolated facade instance plus the fake upstream it talks to.

    "Isolated" is literal: a fresh temporary directory per run holds the SQLite
    file and the storage root, the fake upstream binds an ephemeral loopback
    port, and nothing is reused between scenarios. The whole point of the
    restart leg is that the *second* application object shares the first one's
    database and storage - so those two paths are the only state that crosses.
    """

    def __init__(self, root: Path, *, fake: FakeNyralei, **settings_overrides: Any) -> None:
        self.root = root
        self.fake = fake
        self.settings = Settings(
            client_token=CLIENT_TOKEN,
            client_id=CLIENT_ID,
            db_path=str(root / "facade.sqlite3"),
            storage_root=str(root / "storage"),
            nyralei_base_url=fake.base_url,
            nyralei_token=UPSTREAM_TOKEN,
            nyralei_version="placeholder-pin",
            nyralei_timeout_seconds=5.0,
            **settings_overrides,
        )
        self.app: Any = None
        self._entered: Any = None
        self._client: Any = None

    # -- lifecycle ---------------------------------------------------------- #

    def start(self) -> "Harness":
        """Build the application and enter its lifespan.

        ``run_dispatcher=True`` starts the single dispatcher on lifespan
        start-up, which is the deployed shape and therefore the one the smoke
        must exercise. ``run_cleanup=False``: retention is not part of the Core
        scenario script and a cleanup pass could reclaim an artifact mid-run.
        """
        from starlette.testclient import TestClient

        upstream = NyraleiClient(
            self.settings.nyralei_base_url,
            UPSTREAM_TOKEN,
            "placeholder-pin",
            connect_timeout=2.0,
            read_timeout=5.0,
        )
        self.app = create_app(
            self.settings,
            nyralei_client=upstream,
            run_dispatcher=True,
            run_cleanup=False,
        )
        self._client = TestClient(self.app)
        self._entered = self._client.__enter__()
        return self

    def stop(self) -> None:
        """Leave the lifespan: stop dispatcher and cleanup, close the database."""
        if self._entered is not None:
            try:
                self._client.__exit__(None, None, None)
            finally:
                self._entered = None
                self._client = None
        self.app = None

    # -- request helpers ---------------------------------------------------- #

    @property
    def http(self) -> Any:
        return self._client

    @property
    def auth(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {CLIENT_TOKEN}"}

    def upload(self, *, key: str | None = IDEMPOTENCY_KEY) -> Any:
        headers = dict(self.auth)
        if key is not None:
            headers["Idempotency-Key"] = key
        return self._client.post(
            UPLOAD_PATH,
            headers=headers,
            files={"file": ("smoke.wav", AUDIO_BYTES, "audio/wav")},
            data={},
        )

    def job(self, job_id: str) -> dict[str, Any]:
        response = self._client.get(f"/v1/transcriptions/{job_id}", headers=self.auth)
        return {"status_code": response.status_code, "body": response.json()}

    def result(self, job_id: str) -> Any:
        return self._client.get(f"/v1/transcriptions/{job_id}/result", headers=self.auth)

    def artifact(self, job_id: str, name: str) -> Any:
        return self._client.get(
            f"/v1/transcriptions/{job_id}/artifact/{name}", headers=self.auth
        )

    # -- J5 legacy isolation ------------------------------------------------- #

    def downgrade_to_legacy_submit(self, job_id: str) -> None:
        """Rewrite a J5-created Job into the pre-cutover ``kind='submit'`` shape.

        This smoke exercises the legacy Nyralei facade path, which the J5 atomic
        cutover removed from the target startup path but deliberately kept as a
        short-term rollback asset. The public create route now writes the
        new-plane command, so this helper - shared with the M1 test suite
        (``tests/legacy_compat.py``) - puts the durable Job back into the exact
        legacy shape the dispatcher/reconciler expect. No assertion in the
        scenario changes.
        """
        from legacy_compat import downgrade_to_legacy_submit

        downgrade_to_legacy_submit(self.app.state.database, job_id)

    # -- driving ------------------------------------------------------------ #

    def drive_until_terminal(self, job_id: str, *, timeout: float = 30.0) -> list[str]:
        """Run dispatch + reconcile passes until the job is terminal.

        The dispatcher's own background loop is running; ``run_once`` is called
        here too so a pass happens on this thread's schedule rather than
        depending on the loop's sleep interval. Both are the same code path, and
        ``run_once`` is safe to call alongside the loop - the store serialises it.
        """
        sequence: list[str] = []
        deadline = time.monotonic() + timeout
        dispatcher = self.app.state.deps.dispatcher
        while time.monotonic() < deadline:
            dispatcher.run_once()
            row = self.app.state.database.get_job(job_id)
            if row is None:
                break
            marker = _status_marker(row)
            if not sequence or sequence[-1] != marker:
                sequence.append(marker)
            if row["status"] in ("completed", "failed", "cancelled"):
                break
            time.sleep(0.05)
        return sequence


def _status_marker(row: dict[str, Any]) -> str:
    """``status`` plus the internal phase - the two together are the real state."""
    phase_value = row.get("upstream_phase") or "-"
    return f"{row['status']}/{phase_value}"


def _row_view(row: dict[str, Any]) -> dict[str, Any]:
    """A sanitized projection of a job row. No ids, no locator, no payload."""
    return {
        "status": row.get("status"),
        "upstream_phase": row.get("upstream_phase"),
        "dispatch_attempts": row.get("dispatch_attempts"),
        "has_upstream_request_id": bool(row.get("upstream_request_id")),
        "submit_started": row.get("submit_started_at") is not None,
        "acknowledged": row.get("submit_acknowledged_at") is not None,
        "result_sha256": (row.get("result_sha256") or "")[:16] or None,
        "error_code": _error_code(row.get("error_json")),
        "error_retryable": _error_retryable(row.get("error_json")),
    }


def _error_code(raw: Any) -> str | None:
    if not raw:
        return None
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return "<unparseable>"
    if isinstance(payload, dict):
        code = payload.get("code")
        return code if isinstance(code, str) else None
    return None


def _error_retryable(raw: Any) -> bool | None:
    if not raw:
        return None
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if isinstance(payload, dict):
        value = payload.get("retryable")
        return value if isinstance(value, bool) else None
    return None


# --------------------------------------------------------------------------- #
# Scenario A: the Core scenario script
# --------------------------------------------------------------------------- #


def run_core_scenario(root: Path) -> dict[str, Any]:
    """The matrix's Core scenario script, in order, including the restart replay.

    The restart is a real one at the application level: the first app's lifespan
    is exited (dispatcher stopped, database closed), a **new** application is
    built over the same SQLite file and the same storage root, and the same
    upload request is replayed through the public HTTP API. "Same Job" and "same
    artifacts" are then facts about the durable store and the files on disk, not
    about an in-memory object surviving.
    """
    scenario = "core"
    fake = FakeNyralei(script=[phase("in_progress"), phase("completed")])
    report: dict[str, Any] = {"scenario": scenario}
    started = time.perf_counter()
    harness: Harness | None = None
    try:
        harness = Harness(root, fake=fake, reconcile_interval_seconds=0.2).start()

        # --- stage 1: upload + Idempotency-Key -> 202 queued Job ------------- #
        response = harness.upload()
        _check(scenario, "upload", response.status_code == 202, f"status {response.status_code}")
        created = response.json()
        job_id = created["id"]
        report["job"] = {"id_masked": mask_id(job_id), "status": created["status"]}
        _check(scenario, "queued-job", created["status"] == "queued", f"status {created['status']}")
        _check(
            scenario,
            "queued-job",
            created["dispatch_attempts"] == 0,
            f"dispatch_attempts {created['dispatch_attempts']}",
        )
        _check(
            scenario,
            "queued-job",
            created["result"] == {"json": None, "txt": None, "srt": None},
            "a queued job must not name artifacts",
        )

        # --- stage 2: dispatcher submit -> upstream accepted/processing/... -- #
        #
        # J5 isolation: this script exercises the **legacy facade** path (the
        # short-term rollback asset), and the public create route no longer
        # belongs to it. The freshly created Job is rewritten into the
        # pre-cutover ``kind='submit'`` shape so the legacy dispatcher has the
        # real, durable Job it used to be handed. The assertions below are
        # unchanged.
        harness.downgrade_to_legacy_submit(job_id)
        sequence = harness.drive_until_terminal(job_id)
        report["status_sequence"] = sequence
        submits = len(fake.submit_requests)
        report["upstream_submit_posts"] = submits
        _check(scenario, "dispatcher-submit", submits == 1, f"{submits} POSTs to the upstream")

        row = harness.app.state.database.get_job(job_id)
        _check(scenario, "completed", row is not None and row["status"] == "completed",
               f"final status {row['status'] if row else '<missing>'}")
        report["job_after_dispatch"] = _row_view(row)
        _check(
            scenario,
            "completed",
            row["dispatch_attempts"] == 1,
            f"dispatch_attempts {row['dispatch_attempts']}",
        )

        # --- stage 3: canonical JSON/TXT/SRT --------------------------------- #
        artifacts: dict[str, Any] = {}
        bodies: dict[str, bytes] = {}
        for name in ("json", "txt", "srt"):
            artifact_response = harness.artifact(job_id, name)
            _check(
                scenario,
                f"artifact-{name}",
                artifact_response.status_code == 200,
                f"status {artifact_response.status_code}",
            )
            body = artifact_response.content
            bodies[name] = body
            artifacts[name] = {"bytes": len(body), "sha256_16": digest_of(body)}
        report["artifacts"] = artifacts

        # The canonical JSON artifact is what ``result_sha256`` hashes; assert the
        # recorded hash really is that artifact's digest, which is what makes
        # "same artifacts after restart" a checkable claim rather than a hope.
        recorded = row.get("result_sha256")
        _check(
            scenario,
            "artifact-json-hash",
            recorded == hashlib.sha256(bodies["json"]).hexdigest(),
            "result_sha256 does not match the canonical JSON bytes",
        )

        # -- secret hygiene, asserted rather than asserted-in-a-comment ------ #
        joined = b"".join(bodies.values())
        _check(
            scenario,
            "artifact-hygiene",
            CLIENT_TOKEN.encode() not in joined and UPSTREAM_TOKEN.encode() not in joined,
            "a token leaked into an artifact",
        )

        # --- stage 4: restart the facade (same DB, same storage) ------------- #
        before = dict(report["job_after_dispatch"])
        harness.stop()
        harness = Harness(root, fake=fake, reconcile_interval_seconds=0.2).start()
        report["restarted"] = True

        reread = harness.job(job_id)
        _check(scenario, "restart-read", reread["status_code"] == 200,
               f"GET job after restart: {reread['status_code']}")
        _check(
            scenario,
            "restart-read",
            reread["body"]["status"] == "completed",
            f"status after restart {reread['body']['status']}",
        )
        _check(
            scenario,
            "restart-read",
            reread["body"]["dispatch_attempts"] == before["dispatch_attempts"],
            "dispatch_attempts changed across the restart",
        )
        report["job_after_restart"] = _row_view(harness.app.state.database.get_job(job_id))

        # --- stage 5: replay the same request -> same Job, same artifacts ---- #
        replay = harness.upload()
        _check(scenario, "replay", replay.status_code == 202, f"status {replay.status_code}")
        replayed = replay.json()
        _check(scenario, "replay-same-job", replayed["id"] == job_id,
               "replay returned a different Job")
        # The replay returned the (already terminal) Job without writing anything;
        # make sure the downgraded shape is the one the replay read.
        harness.downgrade_to_legacy_submit(job_id)
        report["replay"] = {"id_masked": mask_id(replayed["id"]), "status": replayed["status"]}

        replay_hashes: dict[str, Any] = {}
        for name in ("json", "txt", "srt"):
            replay_response = harness.artifact(job_id, name)
            body = replay_response.content
            replay_hashes[name] = {"bytes": len(body), "sha256_16": digest_of(body)}
        report["artifacts_after_replay"] = replay_hashes
        _check(
            scenario,
            "replay-same-artifacts",
            replay_hashes == artifacts,
            "artifact hashes changed across the restart replay",
        )
        # The restart must not have produced a second upstream submission: the
        # job is already acknowledged, so a re-delivered command only observes.
        _check(
            scenario,
            "replay-no-second-submit",
            len(fake.submit_requests) == 1,
            f"{len(fake.submit_requests)} POSTs to the upstream after the replay",
        )
        report["upstream_submit_posts_after_replay"] = len(fake.submit_requests)

        report["ok"] = True
    except StageFailure as exc:
        report["ok"] = False
        report["failed_stage"] = exc.stage
        report["failure"] = exc.detail
    finally:
        if harness is not None:
            harness.stop()
        fake.close()
        report["duration_seconds"] = round(time.perf_counter() - started, 3)
    return report


# --------------------------------------------------------------------------- #
# Scenario B: the uncertainty fault injection
# --------------------------------------------------------------------------- #
#
# The matrix's second scenario is "let the upstream disconnect after receiving
# the POST" and requires four things of the facade: it enters `reconciling`, it
# queries `result` then `status`, it does **not** send a second POST, and after
# the uncertainty TTL it is `failed` with `retryable=true`.
#
# Those four requirements split across the two faces of one uncertainty window,
# because the facade's own durable evidence decides which face it is in:
#
#   B1 "no acknowledgement"  - the POST left the facade and no answer came back,
#                              so no upstream request id exists. There is nothing
#                              to poll; the job waits out the TTL. This is the
#                              disconnect the matrix names.
#   B2 "delivered but invisible" - the POST was accepted (the id is pinned and
#                              immutable) and the upstream then lost all
#                              knowledge of it, so both routes answer 404. This
#                              is the only face in which result/status can be
#                              queried at all, and it is the one PRD section 3
#                              describes as "两个 404 也只是未知".
#
# Both are run, in that order, against the same kind of injected fault. Running
# only B2 would leave the disconnect unproven; running only B1 would leave the
# result-before-status order unexercised. Neither leg ever re-submits.


def _leg_disconnect(root: Path, report: dict[str, Any]) -> None:
    """B1: the upstream reads the POST, registers it, then drops the connection.

    The facade cannot tell whether the request was accepted, so it must not
    treat the silence as "not sent". It enters ``reconciling``, keeps the public
    status at ``submitting``, retires the outbox command (which is what makes
    "no second POST" survive a crash), and only fails - retryable - once the
    uncertainty TTL expires.
    """
    scenario = "uncertainty"
    fake = FakeNyralei(
        script=[phase("completed")],
        disconnect_on_submit="after_register",
    )
    harness: Harness | None = None
    try:
        harness = Harness(
            root,
            fake=fake,
            uncertainty_ttl_seconds=2.0,
            reconcile_interval_seconds=0.2,
        ).start()

        response = harness.upload()
        _check(scenario, "b1-upload", response.status_code == 202, f"status {response.status_code}")
        job_id = response.json()["id"]
        report["b1_job"] = {"id_masked": mask_id(job_id)}
        # J5 isolation: this leg drives the legacy Nyralei dispatcher/reconciler.
        harness.downgrade_to_legacy_submit(job_id)

        # --- the submit goes out and no answer comes back -------------------- #
        dispatcher = harness.app.state.deps.dispatcher
        dispatcher.run_once()
        posts = len(fake.submit_requests)
        report["b1_upstream_submit_posts"] = posts
        _check(scenario, "b1-submit-post", posts == 1, f"{posts} POSTs to the upstream")
        # "The upstream received it" is asserted against the fake's own record,
        # not assumed: a fake that never saw the POST would make the rest moot.
        _check(
            scenario,
            "b1-upstream-received",
            bool(fake.registered_request_ids),
            "the fake never registered the request, so nothing was received",
        )

        row = harness.app.state.database.get_job(job_id)
        _check(scenario, "b1-reconciling", row is not None, "the job vanished")
        report["b1_job_after_submit"] = _row_view(row)
        _check(
            scenario,
            "b1-reconciling",
            row["upstream_phase"] == "reconciling",
            f"upstream_phase {row['upstream_phase']!r}",
        )
        _check(
            scenario,
            "b1-reconciling",
            row["status"] == "submitting",
            f"status {row['status']!r} (a possibly-delivered submit must not move on)",
        )
        _check(
            scenario,
            "b1-no-correlation",
            row["upstream_request_id"] is None,
            "no id can be known from a disconnected POST",
        )
        outbox = harness.app.state.database.list_outbox(job_id)
        _check(
            scenario,
            "b1-outbox-retired",
            bool(outbox) and outbox[0]["status"] == "done",
            f"outbox status {outbox[0]['status'] if outbox else '<missing>'}",
        )

        # --- the TTL expires: failed, retryable, still exactly one POST ------ #
        sequence: list[str] = [_status_marker(row)]
        deadline = time.monotonic() + 20.0
        rounds = 0
        while time.monotonic() < deadline:
            dispatcher.run_once()
            rounds += 1
            current = harness.app.state.database.get_job(job_id)
            if current is None:
                break
            marker = _status_marker(current)
            if sequence[-1] != marker:
                sequence.append(marker)
            if current["status"] == "failed":
                break
            time.sleep(0.2)

        report["b1_status_sequence"] = sequence
        report["b1_reconcile_rounds"] = rounds
        final = harness.app.state.database.get_job(job_id)
        _check(scenario, "b1-ttl-failed", final is not None, "the job vanished")
        report["b1_job_final"] = _row_view(final)
        _check(
            scenario,
            "b1-ttl-failed",
            final["status"] == "failed",
            f"final status {final['status']!r} after the uncertainty TTL",
        )
        _check(
            scenario,
            "b1-ttl-retryable",
            _error_retryable(final.get("error_json")) is True,
            f"retryable={_error_retryable(final.get('error_json'))}",
        )
        # ``upstream_failed`` is the documented vocabulary for both an upstream
        # negative decision and an expired uncertainty window; ``retryable=true``
        # is what tells the two apart, so the code is only meaningful next to it
        # (asserted immediately above).
        _check(
            scenario,
            "b1-ttl-code",
            _error_code(final.get("error_json")) == "upstream_failed",
            f"error code {_error_code(final.get('error_json'))!r}",
        )
        posts_after = len(fake.submit_requests)
        report["b1_upstream_submit_posts_after_ttl"] = posts_after
        _check(
            scenario,
            "b1-no-second-submit",
            posts_after == 1,
            f"{posts_after} POSTs: the facade submitted again",
        )

        # --- a restart must not resurrect the submit ------------------------- #
        harness.stop()
        harness = Harness(
            root,
            fake=fake,
            uncertainty_ttl_seconds=2.0,
            reconcile_interval_seconds=0.2,
        ).start()
        harness.app.state.deps.dispatcher.run_once()
        posts_after_restart = len(fake.submit_requests)
        report["b1_upstream_submit_posts_after_restart"] = posts_after_restart
        _check(
            scenario,
            "b1-restart-no-resubmit",
            posts_after_restart == 1,
            f"{posts_after_restart} POSTs after the restart",
        )
    finally:
        if harness is not None:
            harness.stop()
        fake.close()


def _leg_delivered_but_invisible(root: Path, report: dict[str, Any]) -> None:
    """B2: the POST is accepted, then the upstream forgets the id.

    ``forget_after=0`` makes the pinned upstream's in-memory, TTL-bounded store
    answer 404 for the id it just issued - which is indistinguishable, from the
    facade, from a restarted or expired upstream. The facade holds an immutable
    correlation, so it can and must poll: ``result`` first, then ``status``.
    Two 404s are "unknown", so the job keeps reconciling until the TTL and only
    then fails retryable - and the upstream's POST count stays at one.
    """
    scenario = "uncertainty"
    fake = FakeNyralei(script=[phase("completed")], forget_after=0.0)
    harness: Harness | None = None
    try:
        harness = Harness(
            root,
            fake=fake,
            uncertainty_ttl_seconds=2.0,
            reconcile_interval_seconds=0.2,
        ).start()

        response = harness.upload()
        _check(scenario, "b2-upload", response.status_code == 202, f"status {response.status_code}")
        harness.downgrade_to_legacy_submit(response.json()["id"])
        job_id = response.json()["id"]
        report["b2_job"] = {"id_masked": mask_id(job_id)}

        dispatcher = harness.app.state.deps.dispatcher
        dispatcher.run_once()
        posts = len(fake.submit_requests)
        report["b2_upstream_submit_posts"] = posts
        _check(scenario, "b2-submit-post", posts == 1, f"{posts} POSTs to the upstream")

        row = harness.app.state.database.get_job(job_id)
        _check(scenario, "b2-accepted", row is not None, "the job vanished")
        _check(
            scenario,
            "b2-accepted",
            row["upstream_request_id"] is not None,
            "an accepted 202 must pin the upstream request id",
        )
        report["b2_job_after_submit"] = _row_view(row)

        # --- reconcile: result, then status, both 404 ------------------------ #
        sequence: list[str] = [_status_marker(row)]
        deadline = time.monotonic() + 20.0
        rounds = 0
        while time.monotonic() < deadline:
            dispatcher.run_once()
            rounds += 1
            current = harness.app.state.database.get_job(job_id)
            if current is None:
                break
            marker = _status_marker(current)
            if sequence[-1] != marker:
                sequence.append(marker)
            if current["status"] == "failed":
                break
            time.sleep(0.2)

        report["b2_status_sequence"] = sequence
        report["b2_reconcile_rounds"] = rounds

        # The fake records every request in arrival order, so the frozen
        # result -> status order is read off the upstream rather than inferred.
        queried = _order_summary(
            [record.path for record in fake.requests if record.method == "GET"]
        )
        report["b2_upstream_queries"] = queried
        _check(
            scenario,
            "b2-reconcile-queried",
            queried["result_queries"] >= 1 and queried["status_queries"] >= 1,
            "the reconciler did not query both routes",
        )
        _check(
            scenario,
            "b2-reconcile-order",
            queried["first_result_before_first_status"] is True,
            "result was not queried before status",
        )

        posts_after = len(fake.submit_requests)
        report["b2_upstream_submit_posts_after_reconcile"] = posts_after
        _check(
            scenario,
            "b2-no-second-submit",
            posts_after == 1,
            f"{posts_after} POSTs: two 404s were misread as a licence to re-submit",
        )

        final = harness.app.state.database.get_job(job_id)
        _check(scenario, "b2-ttl-failed", final is not None, "the job vanished")
        report["b2_job_final"] = _row_view(final)
        _check(
            scenario,
            "b2-ttl-failed",
            final["status"] == "failed",
            f"final status {final['status']!r} after the uncertainty TTL",
        )
        _check(
            scenario,
            "b2-ttl-retryable",
            _error_retryable(final.get("error_json")) is True,
            f"retryable={_error_retryable(final.get('error_json'))}",
        )
    finally:
        if harness is not None:
            harness.stop()
        fake.close()


def run_uncertainty_scenario(root: Path) -> dict[str, Any]:
    """Both faces of the uncertainty window, with the upstream POST count shown.

    The count is the objective number the task book asks for: after the whole
    scenario - disconnect, reconcile rounds, TTL expiry and a facade restart -
    the upstream must have seen exactly **one** POST per job.
    """
    started = time.perf_counter()
    report: dict[str, Any] = {"scenario": "uncertainty"}
    try:
        _leg_disconnect(root / "disconnect", report)
        _leg_delivered_but_invisible(root / "invisible", report)
        report["upstream_submit_posts"] = (
            report.get("b1_upstream_submit_posts", 0)
            + report.get("b2_upstream_submit_posts", 0)
        )
        report["upstream_submit_posts_after_reconcile"] = (
            report.get("b1_upstream_submit_posts_after_ttl", 0)
            + report.get("b2_upstream_submit_posts_after_reconcile", 0)
        )
        report["upstream_submit_posts_after_restart"] = report.get(
            "b1_upstream_submit_posts_after_restart", 0
        )
        report["ok"] = True
    except StageFailure as exc:
        report["ok"] = False
        report["failed_stage"] = exc.stage
        report["failure"] = exc.detail
    report["duration_seconds"] = round(time.perf_counter() - started, 3)
    return report


def _order_summary(paths: list[str]) -> dict[str, Any]:
    """Summarize the upstream query order without printing any path or id.

    Only the *kind* of each query is reported (``result``/``status``/``other``),
    so the ordering claim is checkable from the output while no request id - and
    therefore no upstream correlation - appears in it.
    """

    def kind(path: str) -> str:
        if path.endswith("/result"):
            return "result"
        if path.endswith("/status"):
            return "status"
        return "other"

    kinds = [kind(path) for path in paths]
    first_result = kinds.index("result") if "result" in kinds else None
    first_status = kinds.index("status") if "status" in kinds else None
    return {
        "result_queries": kinds.count("result"),
        "status_queries": kinds.count("status"),
        "sequence": "->".join(_collapse(kinds)),
        "first_result_before_first_status": (
            first_result is not None
            and first_status is not None
            and first_result < first_status
        ),
    }


def _collapse(kinds: list[str]) -> list[str]:
    """Collapse consecutive repeats: ``a a b a`` -> ``a b a``."""
    collapsed: list[str] = []
    for item in kinds:
        if not collapsed or collapsed[-1] != item:
            collapsed.append(item)
    return collapsed


# --------------------------------------------------------------------------- #
# Reporting
# --------------------------------------------------------------------------- #

_SCENARIOS = {"core": run_core_scenario, "uncertainty": run_uncertainty_scenario}


#: Report keys printed in this order, so the published fields read first and the
#: per-leg detail follows. Every other key whose name ends in ``_job``,
#: ``_artifacts`` or ``_upstream_queries`` is emitted afterwards - that is how a
#: new leg's detail becomes visible without editing this list.
_PRINT_ORDER = (
    "job",
    "status_sequence",
    "artifacts",
    "artifacts_after_replay",
    "job_after_dispatch",
    "job_after_restart",
    "upstream_queries",
    "upstream_submit_posts",
    "upstream_submit_posts_after_replay",
    "upstream_submit_posts_after_reconcile",
    "upstream_submit_posts_after_restart",
    "reconcile_rounds",
    "duration_seconds",
)


def _print_human(report: dict[str, Any], *, index: int, total: int) -> None:
    """Print one scenario's sanitized summary.

    Structure: the job and its state transitions, then the artifact hashes, then
    the upstream counters that carry the ordering and no-double-submit claims.
    Per-leg keys (``b1_*``/``b2_*``) are appended after the fixed list so the
    uncertainty scenario's two faces are readable side by side.
    """
    print(f"== scenario {index}/{total}: {report['scenario']} ==")

    def emit(key: str) -> None:
        if key not in report:
            return
        value = report[key]
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False, sort_keys=True)
        print(f"  {key}: {value}")

    for key in _PRINT_ORDER:
        emit(key)

    detail = sorted(
        key
        for key in report
        if key not in _PRINT_ORDER
        and (
            "_job" in key  # b1_job, b1_job_after_submit, b2_job_final, ...
            or "_artifacts" in key
            or "_upstream_queries" in key
            or key.endswith(("_sequence", "_posts", "_rounds", "_ttl"))
        )
    )
    for key in detail:
        emit(key)

    if report.get("ok"):
        print("  result: PASS")
    else:
        print(f"  result: FAIL at stage '{report.get('failed_stage')}' "
              f"({report.get('failure')})")
    print()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--scenario",
        choices=sorted(_SCENARIOS),
        action="append",
        help="run only this scenario (repeatable; default: both, in matrix order)",
    )
    parser.add_argument("--json", action="store_true", help="emit JSON instead of text")
    parser.add_argument(
        "--keep-workdir",
        action="store_true",
        help="do not delete the temporary SQLite/storage directory (debugging only)",
    )
    args = parser.parse_args(argv)

    names = args.scenario or ["core", "uncertainty"]
    reports: list[dict[str, Any]] = []
    workdir = tempfile.mkdtemp(prefix="stt-hub-m1-smoke-")
    if not args.json:
        print("stt-hub M1 facade smoke (isolated SQLite/storage, fake upstream on loopback)")
        print(f"  python: {sys.version.split()[0]}")
        print(f"  workdir: <temporary> (isolated per run, removed at exit)")
        print()
    try:
        for index, name in enumerate(names, start=1):
            root = Path(workdir) / name
            root.mkdir(parents=True, exist_ok=True)
            report = _SCENARIOS[name](root)
            reports.append(report)
            if not args.json:
                _print_human(report, index=index, total=len(names))
    finally:
        if not args.keep_workdir:
            import shutil

            shutil.rmtree(workdir, ignore_errors=True)

    if args.json:
        print(json.dumps({"scenarios": reports}, ensure_ascii=False, indent=2, sort_keys=True))

    failed = [report for report in reports if not report.get("ok")]
    if failed:
        for report in failed:
            print(
                f"FAIL: scenario '{report['scenario']}' failed at stage "
                f"'{report.get('failed_stage')}': {report.get('failure')}",
                file=sys.stderr,
            )
        return 1
    return 0


if __name__ == "__main__":  # pragma: no cover - exercised as a script
    try:
        sys.exit(main())
    except Exception as exc:  # pragma: no cover - harness-level failure
        print(f"HARNESS ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(2)
