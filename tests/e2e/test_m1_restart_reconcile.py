"""WP10 E2E: facade restart, idempotent replay, and the uncertainty window.

This module freezes the two scenarios of ``docs/m1/acceptance-matrix.md``
("Core 场景脚本" and the fault injection that follows it) as pytest cases. It
does **not** re-implement them: both scenarios live in
``scripts/smoke/m1_facade_smoke.py``, which is the artefact a reviewer runs by
hand, and this module drives that same code so the automated and the manual
acceptance evidence can never disagree. What is added here is the part a smoke
script cannot give - per-property test names a reviewer can select, and the
extra assertions each property deserves.

The five properties under test:

1. **In-process restart, same SQLite and storage** (A10): a second application
   object built over the first one's database and storage - the first's lifespan
   having exited, so its dispatcher is stopped and its connection closed - finds
   the same job in the same state, with ``dispatch_attempts`` unchanged and the
   upstream correlation intact.
2. **Replay returns the same Job and the same artifacts** (A06/A12): replaying
   the original request (same ``Idempotency-Key``, same bytes) answers ``202``
   with the original job id, and every artifact re-reads to the identical
   SHA-256.
3. **No double submission** (A07/A09): across the whole core scenario - submit,
   completion, restart, replay - the fake upstream received exactly one POST.
4. **The disconnect fault injection** (A09): an upstream that receives the POST
   and drops the connection leaves the job ``submitting`` with
   ``upstream_phase='reconciling'``, its outbox command retired, and - after the
   uncertainty TTL - ``failed`` with ``retryable=true``. Never a second POST,
   including across a restart.
5. **result before status** (A09): when the upstream accepted the POST and then
   lost the id (both routes 404), the reconciler queries ``result`` before
   ``status`` on every round, and two 404s never become a licence to re-submit.

Everything runs against the in-process fake upstream in
``tests/fakes/fake_nyralei.py`` on loopback, with an isolated SQLite file and
storage root per test. No test here dials a real upstream, resolves a real name,
or reaches any deployed host; every literal is a placeholder (A15).
"""

from __future__ import annotations

import hashlib
import importlib.util
import sys
from pathlib import Path
from typing import Any

import pytest
from starlette.testclient import TestClient

from stt_hub.config import Settings
from stt_hub.server.app import create_app

# --------------------------------------------------------------------------- #
# The smoke module, imported by path
# --------------------------------------------------------------------------- #
#
# ``scripts/smoke/`` is not a package - it is a directory of operator scripts -
# so it is loaded by file path. Importing it (rather than copying its scenario
# functions) is deliberate: the acceptance harness and these tests must be the
# *same* code, or the automated evidence and the manual evidence can drift and
# a reviewer has to check both. The module is inert at import time (``main`` is
# guarded), so loading it here starts nothing.

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SMOKE_PATH = _REPO_ROOT / "scripts" / "smoke" / "m1_facade_smoke.py"

if str(_REPO_ROOT / "tests") not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT / "tests"))


def _load_smoke() -> Any:
    spec = importlib.util.spec_from_file_location("m1_facade_smoke", _SMOKE_PATH)
    assert spec is not None and spec.loader is not None, f"cannot load {_SMOKE_PATH}"
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("m1_facade_smoke", module)
    spec.loader.exec_module(module)
    return module


smoke = _load_smoke()


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #


@pytest.fixture()
def core_run(tmp_path: Path, loopback) -> dict[str, Any]:
    """The whole Core scenario script, run once per test that needs it.

    The scenario itself performs the restart and the replay, so a test that
    asserts on the post-restart world needs the ``Harness`` the scenario left
    behind, not just its report. ``core_run`` therefore returns both: the
    sanitized report the smoke prints, and a factory that rebuilds a facade over
    the *same* database and storage (which is what "the state survived" means).
    """
    root = tmp_path / "core"
    root.mkdir(parents=True, exist_ok=True)
    report = smoke.run_core_scenario(root)
    assert report["ok"], (
        f"core scenario failed at stage {report.get('failed_stage')!r}: "
        f"{report.get('failure')}"
    )
    return {"report": report, "root": root}


@pytest.fixture()
def uncertainty_run(tmp_path: Path, loopback) -> dict[str, Any]:
    """The whole uncertainty scenario, disconnect leg and invisible-id leg."""
    root = tmp_path / "uncertainty"
    root.mkdir(parents=True, exist_ok=True)
    report = smoke.run_uncertainty_scenario(root)
    assert report["ok"], (
        f"uncertainty scenario failed at stage {report.get('failed_stage')!r}: "
        f"{report.get('failure')}"
    )
    return {"report": report, "root": root}


def _settings(root: Path, **overrides: Any) -> Settings:
    """Settings pointing at an existing run's database and storage."""
    values: dict[str, Any] = {
        "client_token": smoke.CLIENT_TOKEN,
        "client_id": smoke.CLIENT_ID,
        "db_path": str(root / "facade.sqlite3"),
        "storage_root": str(root / "storage"),
        "nyralei_base_url": "http://nyralei.invalid",
        "nyralei_token": smoke.UPSTREAM_TOKEN,
    }
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]


# --------------------------------------------------------------------------- #
# 1-3. The Core scenario script, property by property
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_the_core_scenario_completes_every_stage(
    core_run: dict[str, Any], loopback
) -> None:
    """Every stage of the matrix's Core script reached its documented outcome.

    The stage names are the script's own, so a failure in the smoke names the
    same stage a reviewer would see on the command line.
    """
    report = core_run["report"]
    assert report["status_sequence"] == ["processing/-", "completed/-"]
    assert report["artifacts"]["json"]["bytes"] > 0
    assert report["artifacts"]["txt"]["bytes"] > 0
    assert report["artifacts"]["srt"]["bytes"] > 0
    assert report["replay"]["status"] == "completed"


@pytest.mark.loopback
def test_the_replay_returns_the_same_job_and_identical_artifacts(
    core_run: dict[str, Any], loopback
) -> None:
    """A06/A12: same ``Idempotency-Key`` -> same Job, byte-identical artifacts.

    The artifact hashes are compared as whole dicts (size *and* digest), so a
    trivially "same length, different content" result cannot pass, and the
    comparison covers all three canonical artifacts rather than the JSON alone.
    """
    report = core_run["report"]
    assert report["replay"]["id_masked"] == report["job"]["id_masked"]
    assert report["artifacts_after_replay"] == report["artifacts"]


@pytest.mark.loopback
def test_the_restart_preserves_state_and_correlation(
    core_run: dict[str, Any], loopback
) -> None:
    """A10: the restart is at the application level, over the same files.

    The comparison is between the projection taken *before* the first app's
    lifespan exited and the one taken after the second app was built, so
    "nothing changed" is a statement about durable state rather than about
    an object that happened to stay in memory.
    """
    report = core_run["report"]
    before = report["job_after_dispatch"]
    after = report["job_after_restart"]
    assert after["status"] == "completed"
    assert after["dispatch_attempts"] == before["dispatch_attempts"] == 1
    assert after["has_upstream_request_id"] is True
    assert after["result_sha256"] == before["result_sha256"]


@pytest.mark.loopback
def test_the_core_scenario_never_submits_twice(
    core_run: dict[str, Any], loopback
) -> None:
    """A07/A09: one POST across submit, completion, restart and replay.

    The number is the fake upstream's own count of POSTs to the submit route -
    an objective observation, not an inference from the facade's state.
    """
    report = core_run["report"]
    assert report["upstream_submit_posts"] == 1
    assert report["upstream_submit_posts_after_replay"] == 1


@pytest.mark.loopback
def test_a_rebuilt_facade_reads_the_same_artifacts_from_disk(
    core_run: dict[str, Any], loopback
) -> None:
    """The artifacts outlive the process that wrote them.

    This reads them back through a **third** application object built after the
    scenario finished, so the hash is verified against the bytes on disk rather
    than against anything the scenario cached, and the digest the store recorded
    is checked against the same bytes (the integrity check the result route
    performs on every read).
    """
    root = core_run["root"]
    settings = _settings(root)
    app = create_app(settings, nyralei_client=None)
    with TestClient(app) as client:
        headers = {"Authorization": f"Bearer {smoke.CLIENT_TOKEN}"}
        listing = client.get("/v1/transcriptions", headers=headers)
        assert listing.status_code == 200
        jobs = listing.json()["data"]
        assert len(jobs) == 1
        job_id = jobs[0]["id"]
        assert jobs[0]["status"] == "completed"

        # Read the Job through the detail route: that is where the per-job
        # ``result`` locators are rendered (the list route has no job id in its
        # path to build them from, so it reports ``null`` there by design).
        detail = client.get(f"/v1/transcriptions/{job_id}", headers=headers)
        assert detail.status_code == 200
        body_doc = detail.json()
        assert body_doc["status"] == "completed"
        assert body_doc["result"]["json"] == f"/v1/transcriptions/{job_id}/result"
        assert body_doc["result"]["txt"] is not None
        assert body_doc["result"]["srt"] is not None

        body = client.get(
            f"/v1/transcriptions/{job_id}/artifact/json", headers=headers
        ).content
        assert body, "the canonical artifact must not be empty"
        assert hashlib.sha256(body).hexdigest().startswith(
            core_run["report"]["artifacts"]["json"]["sha256_16"]
        )


# --------------------------------------------------------------------------- #
# 4. The disconnect fault injection
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_the_disconnect_leaves_the_job_reconciling(
    uncertainty_run: dict[str, Any], loopback
) -> None:
    """A09: a possibly-delivered submit is never treated as "not sent".

    The public status stays ``submitting`` - it must not advance to
    ``processing`` on no evidence - and the internal phase records that an
    uncertainty window is open.
    """
    after = uncertainty_run["report"]["b1_job_after_submit"]
    assert after["status"] == "submitting"
    assert after["upstream_phase"] == "reconciling"
    assert after["has_upstream_request_id"] is False
    assert after["submit_started"] is True


@pytest.mark.loopback
def test_the_disconnect_retires_the_outbox_command(
    uncertainty_run: dict[str, Any], loopback
) -> None:
    """The command is retired, which is what makes "no re-submit" crash-proof.

    Without this, a crash between the POST and the ack would leave a ``pending``
    item that a restarted dispatcher could claim - and the "never a second
    submit" rule would then depend on a rule rather than on the durable row.
    The smoke asserts it too; it is repeated here because it is the property
    that carries the guarantee across a restart.
    """
    root = uncertainty_run["root"] / "disconnect"
    settings = _settings(root, uncertainty_ttl_seconds=2.0)
    from stt_hub.server import db as store

    database = store.Database(settings.db_path)
    try:
        rows, _cursor = database.list_jobs(client_id=smoke.CLIENT_ID, limit=10)
        assert len(rows) == 1
        outbox = database.list_outbox(rows[0]["id"])
        assert outbox and outbox[0]["status"] == store.OUTBOX_DONE
    finally:
        database.close()


@pytest.mark.loopback
def test_the_uncertainty_ttl_fails_the_job_retryable(
    uncertainty_run: dict[str, Any], loopback
) -> None:
    """A09: TTL expiry -> ``failed`` with ``retryable=true``.

    The failure is terminal and the retryable flag is the honest answer to the
    client: this job will never be sent again by the facade, so a client that
    wants to accept the duplicate-inference risk must create a *new* job with a
    new key.
    """
    final = uncertainty_run["report"]["b1_job_final"]
    assert final["status"] == "failed"
    assert final["error_code"] == "upstream_failed"
    assert final["error_retryable"] is True
    assert final["upstream_phase"] == "reconciling"


@pytest.mark.loopback
def test_the_disconnect_never_produces_a_second_post(
    uncertainty_run: dict[str, Any], loopback
) -> None:
    """The fault injection's central assertion: the upstream POST count.

    It is checked at three moments - right after the disconnect, after the
    uncertainty window has fully run, and after a facade restart over the same
    database - because each is a different way a second submission could sneak
    in.
    """
    report = uncertainty_run["report"]
    assert report["b1_upstream_submit_posts"] == 1
    assert report["b1_upstream_submit_posts_after_ttl"] == 1
    assert report["b1_upstream_submit_posts_after_restart"] == 1


@pytest.mark.loopback
def test_the_disconnect_status_sequence_has_no_resurrection(
    uncertainty_run: dict[str, Any], loopback
) -> None:
    """The job never leaves ``submitting``/``reconciling`` until it fails.

    A job that bounced back to ``queued`` would be re-submitted on the next
    pass, so the absence of that transition in the recorded sequence is the
    durable half of "never a second POST".
    """
    sequence = uncertainty_run["report"]["b1_status_sequence"]
    assert sequence[0] == "submitting/reconciling"
    assert sequence[-1] == "failed/reconciling"
    assert not any(entry.startswith("queued") for entry in sequence)


# --------------------------------------------------------------------------- #
# 5. result before status
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_the_reconciler_queries_result_before_status(
    uncertainty_run: dict[str, Any], loopback
) -> None:
    """A09/PRD section 3: ``result`` first, ``status`` second - every round.

    The order is read off the fake upstream's request log, which records every
    request in arrival order, rather than inferred from the reconciler's code.
    Every observed pair is checked, not just the first one: a reconciler that
    got the order right once and wrong afterwards would still be wrong.
    """
    queried = uncertainty_run["report"]["b2_upstream_queries"]
    assert queried["first_result_before_first_status"] is True
    assert queried["result_queries"] >= 1
    assert queried["status_queries"] >= 1

    pairs = queried["sequence"].split("->")
    # ``sequence`` collapses consecutive repeats, so a correct run reads
    # ``result->status`` repeated; assert every adjacent pair is in that order.
    for index in range(0, len(pairs) - 1, 2):
        assert pairs[index] == "result", f"query order was {queried['sequence']}"
        assert pairs[index + 1] == "status", f"query order was {queried['sequence']}"


@pytest.mark.loopback
def test_two_404s_are_unknown_not_a_licence_to_resubmit(
    uncertainty_run: dict[str, Any], loopback
) -> None:
    """The rule this whole scenario exists for.

    The upstream accepted the POST and then lost the id, so ``result`` and
    ``status`` both answer 404. That pair means "no information", not "the
    request never happened": the facade keeps reconciling and its upstream POST
    count stays at one.
    """
    report = uncertainty_run["report"]
    assert report["b2_job_after_submit"]["has_upstream_request_id"] is True
    assert report["b2_upstream_submit_posts"] == 1
    assert report["b2_upstream_submit_posts_after_reconcile"] == 1
    assert report["b2_job_final"]["status"] == "failed"
    assert report["b2_job_final"]["error_retryable"] is True


@pytest.mark.loopback
def test_neither_leg_of_the_uncertainty_scenario_submits_twice(
    uncertainty_run: dict[str, Any], loopback
) -> None:
    """One POST per job, across both legs and the restart.

    Two jobs run in this scenario, so the total is two - and the per-leg counts
    are asserted separately so a failure names the leg that misbehaved.
    """
    report = uncertainty_run["report"]
    assert report["upstream_submit_posts"] == 2
    assert report["upstream_submit_posts_after_reconcile"] == 2
    assert report["b1_upstream_submit_posts_after_restart"] == 1


# --------------------------------------------------------------------------- #
# Harness self-checks: the smoke's output is sanitized (A15)
# --------------------------------------------------------------------------- #


@pytest.mark.loopback
def test_the_smoke_report_contains_no_secret_url_or_path(
    core_run: dict[str, Any], uncertainty_run: dict[str, Any], loopback
) -> None:
    """A15: the smoke's own output carries nothing that must not be pasted.

    The report is what a reviewer copies into evidence, so its hygiene is a
    property of the deliverable and not only of the code under test. Every
    forbidden category is checked by value, not by "looks fine".
    """
    import json

    rendered = json.dumps(
        {"core": core_run["report"], "uncertainty": uncertainty_run["report"]},
        ensure_ascii=False,
        sort_keys=True,
    )
    for forbidden in (
        smoke.CLIENT_TOKEN,
        smoke.UPSTREAM_TOKEN,
        "Bearer",
        "/Users/",
        "storage/",
        "http://127.0.0.1",
        "https://",
        # The placeholder transcript from the WP0 fixture, which the canonical
        # artifacts contain: it must not appear in the report.
        "text-1",
    ):
        assert forbidden not in rendered, f"{forbidden!r} leaked into the smoke report"


def test_the_smoke_masks_every_identifier() -> None:
    """Ids are masked and URLs are reduced to their scheme - by construction."""
    assert smoke.mask_id("job_abcdef123456").startswith("<id:")
    assert "job_abcdef123456" not in smoke.mask_id("job_abcdef123456")

    masked = smoke.mask_url("http://127.0.0.1:9999/v1/audio/transcriptions")
    assert masked.startswith("http://")
    assert "127.0.0.1" not in masked
    assert "9999" not in masked
    assert "/v1/audio" not in masked
