"""Static acceptance for the J8 NAS deployment artifacts.

These tests are the *artifact* half of the NAS package, and they are deliberately
static: they parse the files that ship in the repository and assert the
properties that a review can check without a host. The *runtime* half - the
image actually building on the NAS, the two containers starting, `/readyz`
answering, restart/backup/restore behaving, RSS staying inside its budget and
Garage being untouched - is not reproducible from this file and is recorded as
`docs/evidence/program/j8-2026-09-13.md` instead. Neither half may be read as
proving the other.

What is load-bearing here, and why:

* **The credential shape.** The NAS deployment must never put a secret in a
  container environment. Everything credential-shaped is a docker *secret*
  mounted at `/run/secrets/<name>` and reached through `<VAR>_FILE`. A test that
  only grepped for the word "secret" would not catch a `<VAR>:` entry that
  carries a literal, so the check is structural: the set of environment keys is
  intersected with `stt_hub.secrets.SECRET_VARIABLES`, and that intersection
  must be empty.
* **The port policy.** The Server is reachable from the LAN *and* the tailnet;
  NATS is reachable from loopback and the tailnet but never from the LAN. The
  host has those two addresses on two different interfaces, so an explicit
  per-address publish is what expresses the policy and `0.0.0.0` is what would
  silently break it. The reserved-port list is the set of ports other
  deployments on this host already own.
* **The build provenance.** The image is built from `git archive HEAD`, so the
  build context cannot contain an untracked `.env`, database or credential. The
  driver is where that promise lives, and it is asserted on the text of the
  driver rather than by running it.
* **Hygiene.** No placeholder may quietly become a value: the artifact scan
  refuses a 64-hex run (what the generator produces) and any `*TOKEN=`/
  `*SECRET=`/`*KEY=` assignment whose right-hand side looks like a value rather
  than a path, a `${...}` reference, or an explicit `...` placeholder.

Nothing here starts a container, opens a socket, or reads `/proc`. The tests
that would need a host are the ones the evidence file reports.
"""

from __future__ import annotations

import re
from pathlib import Path

HELPERS_ROOT = Path(__file__).resolve().parents[2]
NAS_DIR = HELPERS_ROOT / "deploy" / "nas"
COMPOSE_PATH = NAS_DIR / "compose.yaml"
DOCKERFILE_PATH = NAS_DIR / "Dockerfile"
REQUIREMENTS_PATH = NAS_DIR / "requirements.txt"
DRIVER_PATH = NAS_DIR / "build-and-deploy.sh"
COMPOSE_ENV_PATH = NAS_DIR / "compose.env.example"
SECRETS_README_PATH = NAS_DIR / "secrets" / "README.md"

#: Ports other deployments on this host already listen on. The J8 pre-flight
#: recorded the live list; this is the *invariant* subset the artifact must not
#: collide with. The evidence file carries the measured list.
RESERVED_PORTS = {
    22,
    80,
    111,
    139,
    222,
    443,
    445,
    662,
    892,
    2049,
    3000,
    3010,
    3900,
    3901,
    3902,
    3903,
    3905,
    5000,
    5001,
    5432,
    5678,
    61208,
    7890,
    7897,
    8000,
    8080,
    8317,
    8787,
    8888,
    9000,
    9100,
    13000,
    25500,
}

#: The default published ports this deployment claims. Kept as literals so the
#: test does not have to evaluate compose interpolation.
EXPECTED_SERVER_PORT = 8188
EXPECTED_NATS_PORT = 4222
EXPECTED_NATS_MONITOR_PORT = 8222


def _parse(path: Path) -> dict:
    # The repository already has one YAML-subset reader, used by the M1
    # deployment tests; reusing it keeps a single understanding of what a
    # compose document is in this test package instead of adding PyYAML as a
    # test dependency and a second parser.
    from tests.deploy.test_config import _parse_yaml_subset

    return _parse_yaml_subset(path.read_text(encoding="utf-8"))


def _directive_text(text: str) -> str:
    """The document with full-line and trailing comments removed.

    A comment is documentation, not configuration, and several of these files
    explain *why* they avoid a value or a port. Asserting on the raw text would
    make the explanation indistinguishable from the thing explained.
    """
    kept = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("#"):
            continue
        if "#" in line:
            line = line.split("#", 1)[0]
        kept.append(line)
    return "\n".join(kept)


def compose() -> dict:
    return _parse(COMPOSE_PATH)


# --------------------------------------------------------------------------- #
# 1. shape
# --------------------------------------------------------------------------- #
def test_compose_declares_two_long_running_services_and_one_opt_in_harness():
    services = compose()["services"]
    assert set(services) == {"nats", "server", "worker-harness"}, (
        "the NAS unit is NATS + the single-process Server, plus exactly one "
        f"opt-in test harness; found {sorted(services)}"
    )
    # The harness must never come up with `up -d`: it is evidence tooling, not
    # part of the deployment, and a second long-running consumer would
    # contradict the single-Worker architecture (ADR-0002).
    assert "harness" in str(services["worker-harness"]["profiles"]), (
        "worker-harness must be behind a compose profile so `up` cannot start it"
    )
    assert "profiles" not in services["server"], "the Server is not optional"
    assert "profiles" not in services["nats"], "the broker is not optional"


def test_server_is_the_documented_single_process_topology():
    env = compose()["services"]["server"]["environment"]
    assert env["STT_HUB_SINGLE_PROCESS"] == "true"
    # The J5 production entrypoint starts the JetStream publisher as the one
    # outbox consumer. Switched off, `/readyz` would fail by design; a NAS
    # deployment that is not draining its outbox is not a deployment.
    assert env["STT_HUB_JS_PUBLISHER_ENABLED"] == "true"
    # The Server must reach the broker over the compose network by service name,
    # not through the published port: the published port exists for the future
    # cross-host Worker, and a Server that used it would be depending on a host
    # address from inside a container.
    assert env["STT_HUB_NATS_URL"] == "nats://nats:4222"
    # Durable state lives under the one writable bind mount.
    assert env["STT_HUB_DB"] == "/var/lib/stt-hub/jobs.db"
    assert env["STT_HUB_STORAGE"] == "/var/lib/stt-hub/storage"


def test_server_has_exactly_one_replica_shape():
    """No scale/replica knob, and no worker-count override."""
    text = _directive_text(COMPOSE_PATH.read_text(encoding="utf-8"))
    for forbidden in ("--workers", "--scale", "--reload", "WEB_CONCURRENCY", "UVICORN_WORKERS"):
        assert forbidden not in text, f"compose carries {forbidden!r}"


def test_the_upload_spool_goes_to_the_durable_volume_not_a_tmpfs():
    """`TMPDIR` must not be the 64 MiB tmpfs, or a large upload becomes a 400.

    Starlette spools the *whole* multipart file part to `tempfile`'s directory
    before the intake adapter sees it. The container's root filesystem is
    read-only and `/tmp` is a small tmpfs, so the default would buffer a large
    upload in RAM and fail with ENOSPC once it exceeds the tmpfs - which the
    multipart parser reports as a parse error, surfacing as `400
    invalid_request` rather than anything that names the real problem.

    That is not hypothetical either: the first J8 attempt uploaded 32 MiB fine
    and failed at 64 MiB against a 64 MiB tmpfs. The fix is to point TMPDIR at
    the facade's own scratch directory under the durable volume.
    """
    server = compose()["services"]["server"]
    tmpdir = server["environment"].get("TMPDIR")
    assert tmpdir, "the Server must pin TMPDIR; the default is the container tmpfs"
    assert str(tmpdir).startswith("/var/lib/stt-hub/"), (
        f"TMPDIR must be inside the one writable bind mount, got {tmpdir!r}"
    )
    # Whatever directory TMPDIR names must be one the image creates and the
    # compose bind mount covers, so `tempfile` never falls back to /tmp.
    assert "\"/var/lib/stt-hub\"" in COMPOSE_PATH.read_text(encoding="utf-8") or (
        "/var/lib/stt-hub" in COMPOSE_PATH.read_text(encoding="utf-8")
    )
    dockerfile = DOCKERFILE_PATH.read_text(encoding="utf-8")
    assert f"mkdir -p {tmpdir}" in dockerfile or "storage/tmp" in dockerfile, (
        "the image must create the spool directory it points TMPDIR at"
    )
    # And the tmpfs must stay small: it is a safety net for small temporaries,
    # not the place a 250 MiB upload is buffered.
    assert re.search(r"- /tmp:size=\d+m", COMPOSE_PATH.read_text(encoding="utf-8")), (
        "the container still needs a bounded /tmp for small temporaries"
    )


# --------------------------------------------------------------------------- #
# 2. binding policy
# --------------------------------------------------------------------------- #
def _published(service: str) -> list[str]:
    return [str(entry) for entry in compose()["services"][service]["ports"]]


def test_server_is_published_on_the_lan_address_and_the_tailscale_address():
    ports = _published("server")
    assert len(ports) == 2, f"expected exactly two bindings, got {ports}"
    prefixes = [entry.split(":")[0].strip('"') for entry in ports]
    # Both are required named addresses, never a wildcard: the host has the LAN
    # address on eth0 and the Tailscale address on tailscale0, and publishing
    # each explicitly is what keeps every other interface - including the
    # docker bridges - unpublished.
    assert all(prefix.startswith("${STT_HUB_NAS_") for prefix in prefixes), prefixes
    assert any("LAN_IP" in prefix for prefix in prefixes), "no LAN binding"
    assert any("TAILSCALE_IP" in prefix for prefix in prefixes), "no Tailscale binding"
    assert all(":?" in entry for entry in ports), (
        "LAN and tailnet bindings must fail closed when their address is unset"
    )
    assert not any("0.0.0.0" in entry for entry in ports), (
        "a wildcard binding would also expose the Server on every docker bridge"
    )
    assert all(entry.endswith(":8080") for entry in ports), (
        "the Server's container port is its image's EXPOSE, 8080"
    )


def test_nats_is_never_published_on_the_lan_address():
    ports = _published("nats")
    lan = [entry for entry in ports if "LAN_IP" in entry]
    assert not lan, f"NATS must not be published on the LAN address: {lan}"
    prefixes = {entry.split(":")[0].strip('"') for entry in ports}
    assert "127.0.0.1" in prefixes, prefixes
    tailnet_ports = [
        entry for entry in ports if entry.startswith("${STT_HUB_NAS_TAILSCALE_IP")
    ]
    assert len(tailnet_ports) == 1, (
        "NATS may be published on loopback (local operations) and on the "
        f"tailnet (the future cross-host Worker) only; got {ports}"
    )
    assert ":?" in tailnet_ports[0], "the tailnet binding must fail closed when unset"
    # The monitoring endpoint is loopback-only: it carries stream/consumer
    # names and counts and has no authentication of its own.
    monitor = [entry for entry in ports if entry.endswith(":8222")]
    assert monitor, "no monitoring binding"
    assert all(entry.startswith("127.0.0.1:") for entry in monitor), monitor


def test_claimed_ports_do_not_collide_with_existing_deployments():
    claimed = {EXPECTED_SERVER_PORT, EXPECTED_NATS_PORT, EXPECTED_NATS_MONITOR_PORT}
    clash = claimed & RESERVED_PORTS
    assert not clash, f"the NAS deployment claims ports already in use: {sorted(clash)}"
    # And the defaults in the artifacts are the ones the evidence records.
    text = COMPOSE_PATH.read_text(encoding="utf-8")
    assert f"STT_HUB_SERVER_PORT:-{EXPECTED_SERVER_PORT}" in text
    assert f"STT_HUB_NATS_PORT:-{EXPECTED_NATS_PORT}" in text
    assert f"STT_HUB_NATS_MONITOR_PORT:-{EXPECTED_NATS_MONITOR_PORT}" in text


# --------------------------------------------------------------------------- #
# 3. credential shape
# --------------------------------------------------------------------------- #
def test_no_secret_variable_is_a_container_environment_entry():
    """The whole point of the `<VAR>_FILE` contract, asserted structurally."""
    from stt_hub.secrets import SECRET_VARIABLES

    services = compose()["services"]
    for name, service in services.items():
        environment = service.get("environment") or {}
        if not isinstance(environment, dict):
            continue
        leaked = sorted(set(environment) & set(SECRET_VARIABLES))
        assert not leaked, (
            f"{name} sets secret variable(s) as environment values: {leaked}; "
            "every credential must be a mounted file reached through <VAR>_FILE"
        )


def test_every_secret_indirection_points_into_the_mounted_secret_directory():
    environment = compose()["services"]["server"]["environment"]
    indirections = {
        key: value for key, value in environment.items() if key.endswith("_FILE")
    }
    assert indirections, "the Server declares no secret indirection at all"
    for key, value in indirections.items():
        assert str(value).startswith("/run/secrets/"), (key, value)
        # The docker secret *name* is the file name under /run/secrets/.
        assert "/" not in str(value)[len("/run/secrets/") :], (key, value)


def test_every_mounted_secret_is_backed_by_a_host_file():
    top = compose()["secrets"]
    mounted = set(compose()["services"]["server"]["secrets"])
    assert mounted <= set(top), f"mounted but not declared: {sorted(mounted - set(top))}"
    for name, entry in top.items():
        assert isinstance(entry, dict) and "file" in entry, f"secret {name!r} has no file"
        path = str(entry["file"])
        assert path.endswith(f"/secrets/{name}"), (name, path)
        # The host path is under the deployment root, i.e. it came from the
        # operator's generated 0600 file and not from the repository.
        assert "/volume1/docker/stt-hub/secrets/" in path or "${STT_HUB_NAS_ROOT" in path, path


def test_the_secret_contract_documentation_names_every_mounted_secret():
    readme = SECRETS_README_PATH.read_text(encoding="utf-8")
    for name in compose()["secrets"]:
        assert name in readme, f"the secrets README does not document {name!r}"
    # The two shapes the loader distinguishes must both be described, because
    # getting the shape wrong is silent (a document read as a bare token).
    assert "bare value" in readme
    assert "KEY=VALUE" in readme


# --------------------------------------------------------------------------- #
# 4. images and dependencies
# --------------------------------------------------------------------------- #
def test_both_images_are_pinned():
    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    assert re.search(
        r"image:\s*nats:2\.10-alpine@sha256:[0-9a-f]{64}", compose_text
    ), "the NATS image must be pinned by manifest-list digest"
    assert "latest" not in compose_text, "a floating tag slipped into the NAS unit"

    dockerfile = DOCKERFILE_PATH.read_text(encoding="utf-8")
    from_lines = [line for line in dockerfile.splitlines() if line.startswith("FROM ")]
    assert from_lines, "no FROM line"
    for line in from_lines:
        assert re.search(r"@sha256:[0-9a-f]{64}\s*$", line), (
            f"base image is not digest-pinned: {line!r}"
        )


def test_the_nats_digest_matches_the_one_the_local_broker_gate_used():
    """The NAS pulls the same broker binary the J3/J4 real-broker tests used.

    `tests/nats_broker.py` is the single place that pins the broker image for
    the local transport gate; importing its constant (rather than repeating the
    digest) is what makes a drift between the two a test failure instead of a
    stale comment.
    """
    from nats_broker import NATS_IMAGE_DIGEST  # tests/ is on sys.path

    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    assert NATS_IMAGE_DIGEST in compose_text, (
        "the NAS deployment must run the same pinned nats-server as the local "
        "transport gate; a different digest would make the NAS evidence a "
        "statement about a different binary"
    )


def test_requirements_are_fully_pinned():
    lines = [
        line.strip()
        for line in REQUIREMENTS_PATH.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert lines, "the dependency list is empty"
    for line in lines:
        assert re.fullmatch(r"[A-Za-z0-9_.\-]+==[A-Za-z0-9_.\-]+", line), (
            f"dependency is not exactly pinned: {line!r}"
        )
    pinned = {line.split("==")[0].lower().replace("_", "-") for line in lines}
    # The hard pin from pyproject.toml: the transport depends on specific
    # client behaviour, so this one may not drift.
    assert "nats-py==2.15.0" in [line.lower() for line in lines]
    for required in ("fastapi", "httpx", "python-multipart", "uvicorn"):
        assert required in pinned, f"{required} missing from the pinned list"


def test_the_wheel_ships_the_sql_migrations():
    """The installed package must carry `migrations/*.sql`, or it cannot start.

    `stt_hub.server.db.discover_migrations` loads the migrations from
    `Path(stt_hub.server.db.__file__).parent / "migrations"` at import/start-up.
    `[tool.setuptools.packages.find]` ships Python packages only, so without an
    explicit `package-data` entry the wheel omits the four `.sql` files and the
    Server exits 1 with `MigrationError: migrations directory not found`.

    That is not a hypothetical: it is what the first J8 NAS image did (recorded
    in `docs/evidence/program/j8-2026-09-13.md`). A source checkout never shows
    it, because the files are simply on disk next to `db.py`, so the only place
    this can be caught cheaply is here - against the build configuration.
    """
    pyproject = (HELPERS_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert "[tool.setuptools.package-data]" in pyproject, (
        "the wheel would omit the SQL migrations and the Server could not start"
    )
    assert re.search(
        r'"stt_hub\.server"\s*=\s*\[\s*"migrations/\*\.sql"\s*\]', pyproject
    ), "package-data must ship stt_hub.server's migrations/*.sql"
    # And the declaration must actually cover the files that exist, so a fifth
    # migration added later cannot silently miss the pattern.
    on_disk = sorted(
        path.name
        for path in (HELPERS_ROOT / "src" / "stt_hub" / "server" / "migrations").glob("*.sql")
    )
    assert on_disk, "no migrations found on disk"
    for name in on_disk:
        assert re.match(r"^\d{3}_[a-z0-9_]+\.sql$", name), (
            f"migration {name!r} would not match the shipped pattern"
        )


# --------------------------------------------------------------------------- #
# 5. the driver's provenance and hygiene promises
# --------------------------------------------------------------------------- #
def test_driver_builds_from_a_git_archive_so_untracked_files_cannot_leak():
    text = DRIVER_PATH.read_text(encoding="utf-8")
    assert "git -C \"$REPO_ROOT\" archive" in text
    assert 'tar -xzf' in text
    # The archive must be taken from HEAD, not from the working tree.
    assert "--format=tar.gz" in text
    assert "status --porcelain" in text, "the driver must notice a dirty tree"


def test_driver_is_fail_fast_and_writes_secrets_restrictively():
    text = DRIVER_PATH.read_text(encoding="utf-8")
    assert "set -euo pipefail" in text
    assert "umask 077" in text, "generated secrets must never be briefly readable"
    assert "openssl rand -hex 32" in text
    assert "chmod 700" in text


def test_driver_never_prints_a_secret_value():
    text = DRIVER_PATH.read_text(encoding="utf-8")
    # `garage key create` is the one command that emits a secret. Its output is
    # captured into a variable and split into the key id (printed) and the
    # secret (written to the file), so the secret must never be echoed.
    assert re.search(r"^\s*echo\b.*\$(sec|secret)\b", text, re.M) is None
    assert not re.search(r"\bcat\b[^\n]*stt_hub_(client|worker|operator)_token", text)
    assert "Secret key never printed" in text or "secret key never printed" in text


def test_driver_does_not_change_garage_configuration_or_layout():
    """The bucket step is a tenant operation, not a Garage change."""
    text = _directive_text(DRIVER_PATH.read_text(encoding="utf-8"))
    for forbidden in (
        "garage layout",
        "garage node",
        "garage bucket delete",
        "garage bucket rename",
        "garage key delete",
        "docker restart garage",
        "garage-nginx-proxy",
    ):
        assert forbidden not in text, f"the driver must not do {forbidden!r}"


def test_compose_never_reconfigures_garage_or_other_deployments():
    text = _directive_text(COMPOSE_PATH.read_text(encoding="utf-8"))
    # Garage appears only as an endpoint this deployment *points at*. It is
    # never defined here, never mounted, and its ports are never re-declared.
    assert "garage:" not in text.split("services:")[1].split("server:")[0]
    for port in ("3900", "3905"):
        assert f":{port}:" not in text.replace("http://<nas-tailnet-ip>:3900", ""), (
            f"the NAS unit publishes port {port}, which belongs to Garage"
        )
    # And no other existing service's port is claimed.
    for port in RESERVED_PORTS:
        assert re.search(rf":{port}:", text) is None, f"compose claims port {port}"


def test_compose_environment_and_the_template_agree():
    """Every key a `--env-file` may override is documented in the template."""
    import re as _re

    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    template = COMPOSE_ENV_PATH.read_text(encoding="utf-8")
    overridable = set(_re.findall(r"\$\{(STT_HUB_[A-Z0-9_]+):-", compose_text))
    overridable |= set(_re.findall(r"\$\{(STT_HUB_[A-Z0-9_]+):\?", compose_text))
    documented = set(_re.findall(r"^(STT_HUB_[A-Z0-9_]+)=", template, _re.M))
    missing = sorted(overridable - documented)
    assert not missing, f"compose reads {missing}, which the template never documents"


# --------------------------------------------------------------------------- #
# 6. hygiene scan over the tracked NAS artifacts
# --------------------------------------------------------------------------- #
_SECRET_ASSIGNMENT = re.compile(
    r"\b[A-Z][A-Z0-9_]*"
    r"(?:TOKEN|SECRET|PASSWORD|ACCESS_KEY|SECRET_KEY)"
    r"\s*[:=]\s*(?P<value>\S+)"
)
#: Anything a right-hand side may legitimately be: a path to a mounted secret,
#: a compose/shell interpolation, a documentation placeholder, or a format
#: specifier that builds the assignment at runtime.
_ALLOWED_RHS_PREFIXES = ("/run/secrets/", "/volume1/", "${", "$", "{{", "%", "<")
_ALLOWED_RHS_VALUES = {"...", "null", "''", '""', "", "unset"}
#: A right-hand side that *does* look like a value: eight or more characters
#: from the alphabet a generated token uses. The generator emits 32 random
#: bytes as hex, so a real value is always far longer than this floor.
_VALUE_SHAPED = re.compile(r"[A-Za-z0-9+/=_-]{8,}")
_HEX64 = re.compile(r"\b[0-9a-f]{64}\b")


def test_no_tracked_nas_artifact_carries_a_secret_shaped_value():
    cases = {
        "compose.yaml": COMPOSE_PATH,
        "Dockerfile": DOCKERFILE_PATH,
        "requirements.txt": REQUIREMENTS_PATH,
        "build-and-deploy.sh": DRIVER_PATH,
        "compose.env.example": COMPOSE_ENV_PATH,
        "secrets/README.md": SECRETS_README_PATH,
        "smoke_public_e2e.py": NAS_DIR / "smoke_public_e2e.py",
        "verify_endpoints.py": NAS_DIR / "verify_endpoints.py",
    }
    for label, path in cases.items():
        text = path.read_text(encoding="utf-8")
        for match in _SECRET_ASSIGNMENT.finditer(text):
            # Strip the markdown/code punctuation a documentation line may put
            # around the right-hand side; what is left is what an operator
            # would copy.
            value = match.group("value").strip().strip("`\"'").rstrip(".,;:)`\"'")
            if value in _ALLOWED_RHS_VALUES or value.startswith(_ALLOWED_RHS_PREFIXES):
                continue
            assert not _VALUE_SHAPED.search(value), (
                f"{label}: {match.group(0)!r} looks like a literal credential; "
                "use a mounted file, a ${...} reference or an explicit `...` "
                "placeholder"
            )
        # A generated secret is 32 random bytes rendered as hex by the driver;
        # one appearing in a tracked artifact means a value was copied back.
        # An image digest is also 64 hex characters, so remove the `sha256:`
        # digests first - a pinned digest is a *commitment to a public binary*,
        # not a credential.
        without_digests = re.sub(r"sha256:[0-9a-f]{64}", "sha256:<digest>", text)
        assert not _HEX64.search(without_digests), f"{label}: contains a 64-hex run"
        # A generated secret is 32 random bytes rendered as hex by the driver;
        # one appearing in a tracked artifact means a value was copied back.
        # An image digest is also 64 hex characters, so remove the `sha256:`
        # digests first - a pinned digest is a *commitment to a public binary*,
        # not a credential.
        without_digests = re.sub(r"sha256:[0-9a-f]{64}", "sha256:<digest>", text)
        assert not _HEX64.search(without_digests), f"{label}: contains a 64-hex run"


def test_the_driver_and_the_compose_unit_agree_on_the_deployment_root():
    driver = DRIVER_PATH.read_text(encoding="utf-8")
    compose_text = COMPOSE_PATH.read_text(encoding="utf-8")
    assert '/volume1/docker/stt-hub' in driver
    assert '${STT_HUB_NAS_ROOT:-/volume1/docker/stt-hub}' in compose_text


# --------------------------------------------------------------------------- #
# 7. runbook / evidence consistency
# --------------------------------------------------------------------------- #
RUNBOOK_PATH = HELPERS_ROOT / "docs" / "program" / "runbook-nas-deploy.md"
EVIDENCE_PATH = HELPERS_ROOT / "docs" / "evidence" / "program" / "j8-2026-09-13.md"


def test_the_nas_runbook_and_evidence_exist():
    assert RUNBOOK_PATH.is_file(), "the NAS runbook is a J8 deliverable"
    # The J8 evidence file is internal material; the public repository does not
    # publish docs/evidence, so its existence and honest-scope checks only run
    # where the file is present.
    if EVIDENCE_PATH.is_file():
        evidence = EVIDENCE_PATH.read_text(encoding="utf-8")
        # The honest-scope sections are the reason this package can be reviewed at
        # all: a missing RPO statement or a missing "not run" list would let the
        # rest of the document read as a stronger claim than it is.
        assert "RPO / durability statement" in evidence
        assert "Not run / pending" in evidence or "Not run / pending / decisions" in evidence


def test_the_runbook_carries_no_credential_shaped_value():
    """The runbook is copy-paste material; it must not carry a live value.

    The evidence file is deliberately *not* scanned by the 64-hex rule: it
    quotes image digests, image ids, a backup content hash and a Garage bucket
    id, which are publishable identifiers and hashes rather than credentials.
    The runbook has no such reason to contain one.
    """
    text = RUNBOOK_PATH.read_text(encoding="utf-8")
    for match in _SECRET_ASSIGNMENT.finditer(text):
        value = match.group("value").strip().strip("`\"'").rstrip(".,;:)`\"'")
        if value in _ALLOWED_RHS_VALUES or value.startswith(_ALLOWED_RHS_PREFIXES):
            continue
        assert not _VALUE_SHAPED.search(value), (
            f"the runbook contains a credential-shaped value: {match.group(0)!r}"
        )
    assert not _HEX64.search(text), "the runbook contains a 64-hex run"
    # A rotation instruction is only useful if it says where the file lives.
    assert "/volume1/docker/stt-hub/secrets/" in text


def test_every_deployment_artifact_the_runbook_names_really_exists():
    """A runbook that installs a file that is not in the tree is a trap."""
    runbook = RUNBOOK_PATH.read_text(encoding="utf-8")
    referenced = set()
    for line in runbook.splitlines():
        for token in line.replace("`", " ").replace("(", " ").replace(")", " ").split():
            cleaned = token.strip("`'\",;:")
            if cleaned.startswith("deploy/nas/") or cleaned.startswith("tests/"):
                referenced.add(cleaned)
    assert referenced, "the runbook names no deployment artifact"
    for relative in sorted(referenced):
        # Only file references are asserted; a directory reference (or a
        # trailing-slash prefix such as `deploy/nas/`) is not an install step.
        if relative.endswith("/") or relative.endswith("...") or "*" in relative:
            continue
        candidate = HELPERS_ROOT / relative
        assert candidate.exists(), f"the runbook references {relative!r}, which does not exist"


def test_every_driver_subcommand_the_runbook_uses_really_exists():
    """The runbook's copy-paste steps must be real subcommands."""
    runbook = RUNBOOK_PATH.read_text(encoding="utf-8")
    driver = DRIVER_PATH.read_text(encoding="utf-8")
    dispatch = driver.split('case "${1:-}" in', 1)[1].split("esac", 1)[0]
    implemented = set(re.findall(r"^\s*([a-z][a-z-]*)\)", dispatch, re.M))
    used = set(
        re.findall(r"build-and-deploy\.sh\s+([a-z][a-z-]*)", runbook)
    )
    assert used, "the runbook never invokes the driver"
    missing = sorted(used - implemented)
    assert not missing, f"the runbook uses {missing}, which the driver does not implement"
    # And the driver's own usage block must not advertise a command it lacks.
    usage = driver.split("case \"${1:-}\" in", 1)[0]
    advertised = set(re.findall(r"build-and-deploy\.sh ([a-z][a-z-]*)", usage))
    assert advertised <= implemented, (
        f"the driver advertises {sorted(advertised - implemented)} but does not implement it"
    )
