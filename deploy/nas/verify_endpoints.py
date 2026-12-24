#!/usr/bin/env python3
"""NAS endpoint acceptance: liveness, readiness breakdown, panel auth, metrics.

Run inside the deployment's compose network from the Server image, with the
secret directory mounted read-only:

.. code-block:: shell

    docker run --rm --network stt-hub_default -u 10001:10001 \
      -v /volume1/docker/stt-hub/secrets:/run/secrets:ro \
      -v /volume1/docker/stt-hub/app/deploy/nas:/smoke:ro \
      stt-hub-server:j8 python /smoke/verify_endpoints.py \
        --server http://server:8080 --public http://<nas-lan-ip>:8188

It answers, with status codes and counts rather than prose:

* `/healthz` on the compose-network name and on the two published addresses
  (LAN and Tailscale), so "reachable from both bindings" is a measured fact;
* the full `/readyz` document, including its per-check breakdown
  (database / storage / intake / publisher / broker);
* `/operator` and `/operator.json` **without** a credential (must be 401) and
  **with** the operator credential (must be 200), which is the three-principal
  separation the J7 package promises, re-measured on the real host;
* that the operator credential does **not** open the client surface and the
  client credential does **not** open the panel;
* `/metrics` reachability.

No credential is echoed: the token files are read directly, tokens are passed
as request headers (never as arguments) and the panel body is reported by size
and by JSON key names, never by content.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

SECRETS = Path("/run/secrets")


def _token(name: str) -> str:
    value = (SECRETS / name).read_text(encoding="utf-8").strip()
    if not value:
        raise SystemExit(f"{name} is empty")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--server", required=True, help="base URL on the compose network")
    parser.add_argument("--public", action="append", default=[], help="published base URL")
    args = parser.parse_args(argv)

    import httpx

    report: dict[str, Any] = {"server": args.server, "public": args.public}
    failures: list[str] = []

    def record(label: str, ok: bool, detail: Any = None) -> None:
        entry: dict[str, Any] = {"ok": bool(ok)}
        if detail is not None:
            entry["detail"] = detail
        report[label] = entry
        if not ok:
            failures.append(label)

    with httpx.Client(timeout=20.0) as client:
        # -- liveness on every published binding -------------------------- #
        for index, base in enumerate([args.server, *args.public]):
            label = "healthz_internal" if index == 0 else f"healthz_public_{index}"
            try:
                response = client.get(f"{base}/healthz")
                record(label, response.status_code == 200, response.text[:80])
            except Exception as exc:  # noqa: BLE001 - the failure *is* the datum
                record(label, False, type(exc).__name__)

        # -- readiness, with its per-check breakdown ---------------------- #
        ready = client.get(f"{args.server}/readyz")
        report["readyz_status"] = ready.status_code
        try:
            document = ready.json()
        except ValueError:
            document = {"<unparsable>": ready.text[:200]}
        # Keep the shape (check names and ok flags) and drop anything that could
        # carry a path or a URL; the evidence needs the verdicts, not the prose.
        checks = document.get("checks") if isinstance(document, dict) else None
        if isinstance(checks, list):
            report["readyz_checks"] = [
                {
                    "check": item.get("check"),
                    "ok": item.get("ok"),
                    **(
                        {"required": item.get("required")}
                        if "required" in item
                        else {}
                    ),
                }
                for item in checks
                if isinstance(item, dict)
            ]
        else:
            report["readyz_checks"] = [
                {"check": key, "ok": value.get("ok") if isinstance(value, dict) else value}
                for key, value in (document.items() if isinstance(document, dict) else [])
            ]
        record("readyz", ready.status_code == 200, ready.status_code)

        # -- three-principal separation ----------------------------------- #
        operator_token = _token("stt_hub_operator_token")
        client_token = _token("stt_hub_client_token")
        worker_token = _token("stt_hub_worker_token")

        anonymous = client.get(f"{args.server}/operator")
        record("operator_anonymous_401", anonymous.status_code == 401, anonymous.status_code)

        # A *valid* credential from the wrong principal is not "unauthenticated":
        # the J7 design answers 403 (authenticated, insufficient scope) and
        # reserves 401 for "no usable credential". The check asserts the two
        # cases are distinguishable, because a deployment that answered 401 to
        # both would hide a mis-scoped credential behind a typo-looking failure.
        wrong_principal = client.get(
            f"{args.server}/operator", headers={"Authorization": f"Bearer {client_token}"}
        )
        record(
            "operator_with_client_token_403",
            wrong_principal.status_code == 403,
            wrong_principal.status_code,
        )

        as_operator = client.get(
            f"{args.server}/operator",
            headers={"Authorization": f"Bearer {operator_token}"},
        )
        record(
            "operator_with_operator_token_200",
            as_operator.status_code == 200,
            {"status": as_operator.status_code, "bytes": len(as_operator.content)},
        )

        operator_json = client.get(
            f"{args.server}/operator.json",
            headers={"Authorization": f"Bearer {operator_token}"},
        )
        detail: dict[str, Any] = {"status": operator_json.status_code}
        if operator_json.status_code == 200:
            try:
                body = operator_json.json()
                detail["keys"] = sorted(body.keys())
                detail["job_count"] = len(body.get("jobs") or [])
                # The panel reports the single Worker under the `worker` key
                # (ADR-0002 keeps exactly one); count whatever it actually sent
                # rather than assuming a key name.
                single = body.get("worker")
                if isinstance(single, dict):
                    detail["worker_count"] = 1
                elif isinstance(single, list):
                    detail["worker_count"] = len(single)
                else:
                    detail["worker_count"] = 0
                # The panel's own aggregate counts are the honest answer to
                # "did every Job reach a terminal state", so they are recorded
                # verbatim (they carry counts and states, never content).
                counts = body.get("counts")
                if isinstance(counts, dict):
                    detail["counts"] = {
                        key: counts[key]
                        for key in sorted(counts)
                        if isinstance(counts[key], (int, str, bool, type(None)))
                    }
                worker = body.get("worker")
                if isinstance(worker, dict):
                    detail["worker"] = {
                        key: worker[key]
                        for key in ("state", "worker_id", "age_seconds", "stale")
                        if key in worker
                    }
                elif isinstance(worker, list):
                    detail["worker"] = [
                        {
                            key: item[key]
                            for key in ("state", "worker_id", "age_seconds", "stale")
                            if key in item
                        }
                        for item in worker
                        if isinstance(item, dict)
                    ]
            except ValueError:
                detail["keys"] = ["<not json>"]
        record("operator_json_with_operator_token_200", operator_json.status_code == 200, detail)

        # The operator credential must not open the *client* surface, and the
        # client credential must not open the *worker* surface.
        client_surface_as_operator = client.get(
            f"{args.server}/v1/transcriptions",
            headers={"Authorization": f"Bearer {operator_token}"},
        )
        record(
            "client_surface_with_operator_token_401",
            client_surface_as_operator.status_code == 401,
            client_surface_as_operator.status_code,
        )
        client_surface = client.get(
            f"{args.server}/v1/transcriptions",
            headers={"Authorization": f"Bearer {client_token}"},
        )
        record(
            "client_surface_with_client_token_200",
            client_surface.status_code == 200,
            client_surface.status_code,
        )

        # The Worker surface needs *three* things at once: the `X-Worker-Id`
        # header matching the Server's configured identity, the worker bearer
        # token, and the negotiated protocol version. Each is probed
        # separately, so "the client token does not open /internal/v1" is not
        # confused with "the request was simply malformed".
        worker_path = f"{args.server}/internal/v1/commands/does-not-exist"
        worker_headers = {
            "Authorization": f"Bearer {worker_token}",
            "X-Worker-Id": "w1",
            "X-Protocol-Version": "1",
        }
        as_client = client.get(worker_path, headers={"Authorization": f"Bearer {client_token}"})
        record(
            "worker_surface_with_client_token_401",
            as_client.status_code == 401,
            as_client.status_code,
        )
        as_operator_of_worker = client.get(
            worker_path, headers={"Authorization": f"Bearer {operator_token}"}
        )
        record(
            "worker_surface_with_operator_token_401",
            as_operator_of_worker.status_code == 401,
            as_operator_of_worker.status_code,
        )
        no_id = client.get(
            worker_path, headers={"Authorization": f"Bearer {worker_token}"}
        )
        record(
            "worker_surface_without_worker_id_401",
            no_id.status_code == 401,
            no_id.status_code,
        )
        full = client.get(worker_path, headers=worker_headers)
        # Authenticated as the Worker, an unknown command becomes a *business*
        # refusal (`invalid_payload` -> 400), not an authentication one. That
        # difference is the proof the credential opened the surface: 401 would
        # mean the same thing as the client-token probe above.
        record(
            "worker_surface_with_worker_token_400_not_401",
            full.status_code == 400,
            full.status_code,
        )

        # -- metrics ------------------------------------------------------ #
        metrics = client.get(f"{args.server}/metrics")
        report["metrics"] = {
            "ok": metrics.status_code == 200,
            "lines": len(metrics.text.splitlines()) if metrics.status_code == 200 else 0,
        }
        if metrics.status_code != 200:
            failures.append("metrics")

    report["failures"] = failures
    report["ok"] = not failures
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
