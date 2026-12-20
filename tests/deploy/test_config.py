"""Static and structural checks for the M1 deployment artifacts (WP8).

What this file is: a *linter over the deliverables of WP8*. It reads
``deploy/compose.m1.yaml``, ``deploy/systemd/stt-hub.service``,
``.env.example`` and the archived M1 runbook from the working tree and asserts
the historical facade properties. These are migration-baseline regressions,
not acceptance tests for the new JS Alpha deployment.

What this file deliberately is **not**:

* it does **not** run docker, docker compose, systemd, an image build, a
  registry lookup or any network call - there is no deployment action here and
  none may be added (WP8 produces artifacts and documentation only);
* it is **not** a YAML library test. ``pyyaml`` is not a runtime dependency of
  this project and adding one for a test would break the "no new runtime
  dependency" rule, so the two structured files are parsed with a small,
  purpose-built reader that understands exactly the subset they use: block
  mappings by indentation, ``key: value`` scalars, block sequences of scalars,
  block sequences of mappings, comments and blank lines. That reader is
  exercised by its own tests below: a reader that silently returns ``{}`` would
  make every structural assertion vacuously true.

The checks are grouped by the deliverable they guard:

1. ``compose``: exactly one service (the facade), single-process shape, no
   Worker/Kafka/consumer/second queue, floating tags refused, secrets by file;
2. ``systemd``: single instance, secret injection by ``EnvironmentFile`` /
   ``LoadCredential`` with mode 0600, explicit single-worker ``ExecStart``,
   restart policy and a read/write path split;
3. ``.env.example``: every variable the facade reads (plus the variables the
   task book names) is present, and no line carries a real secret, a real host,
   a presigned URL or an internal path;
4. ``runbook``: the required operational sections exist and stay value-free.

Every "no real secret" check is a *pattern* check: it looks for the shapes that
make a value a credential (long random-looking tokens, signed query parameters,
access-key ids, private-key headers) and for real-looking hostnames. A
placeholder such as ``REPLACE_WITH_GENERATED_TOKEN`` or
``nyralei.example.invalid`` passes on purpose - a template must contain the
placeholder, not an empty value.
"""

from __future__ import annotations

import ast
import re
import subprocess
from pathlib import Path

import pytest

from stt_hub.config import DEFAULT_MODEL_NAME, ConfigError, Settings

REPO_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_PATH = REPO_ROOT / "deploy" / "compose.m1.yaml"
#: The narrow Garage-only Compose override (M1-R3-002). It is not a second
#: deployment unit: shapes (b)/(c) are the base file plus this one.
GARAGE_OVERRIDE_PATH = REPO_ROOT / "deploy" / "compose.m1.garage.yaml"
UNIT_PATH = REPO_ROOT / "deploy" / "systemd" / "stt-hub.service"
SYSTEMD_DIR = REPO_ROOT / "deploy" / "systemd"
ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
# ADR-0002 archives the old normative documents without discarding their tests.
RUNBOOK_PATH = (
    REPO_ROOT / "docs" / "archive" / "nyralei-facade-2026-09-13"
    / "docs" / "m1" / "runbook.md"
)
CONFIG_PATH = REPO_ROOT / "src" / "stt_hub" / "config.py"


# --------------------------------------------------------------------------- #
# A minimal reader for the block-YAML subset the deployment files use
# --------------------------------------------------------------------------- #


def _strip_comment(line: str) -> str:
    """Drop a trailing ``#`` comment, keeping ``#`` inside quotes.

    None of the values in the deployment files contain a literal ``#``, but a
    quote-aware stripper is what keeps this from becoming a trap the day one
    does.
    """
    out: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(line):
        char = line[index]
        if quote is not None:
            out.append(char)
            if char == quote:
                quote = None
        elif char in ("'", '"'):
            quote = char
            out.append(char)
        elif char == "#" and (not out or out[-1] in (" ", "\t")):
            break
        else:
            out.append(char)
        index += 1
    return "".join(out).rstrip()


def _unquote(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    return value


def _directive_lines(text: str, *, comment_prefixes: tuple[str, ...] = ("#", ";")) -> list[str]:
    """Return non-blank lines that are **not** comments or section headers.

    A deployment artifact documents its own boundaries in comments, and those
    comments legitimately name the things the artifact must not *do* ("this file
    never manages the Kafka consumer"). Assertions about what a file configures
    therefore have to look at directives, not at prose.
    """
    kept: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(comment_prefixes) or line.startswith("["):
            continue
        kept.append(line)
    return kept


def _yaml_directive_text(text: str) -> str:
    """The same, for YAML: strip full-line and trailing comments."""
    kept = [line for line in (_strip_comment(raw).strip() for raw in text.splitlines()) if line]
    return "\n".join(kept)


def _parse_yaml_subset(text: str) -> dict:
    """Parse block mappings/sequences into nested dicts and lists.

    Returns a tree where a mapping is ``dict`` and a sequence is ``list``.
    """
    lines: list[tuple[int, str]] = []
    for raw in text.splitlines():
        stripped = _strip_comment(raw)
        if not stripped.strip():
            continue
        indent = len(stripped) - len(stripped.lstrip(" "))
        lines.append((indent, stripped.strip()))

    def parse_block(start: int, indent: int) -> tuple[object, int]:
        if lines[start][1].startswith("- "):
            return parse_sequence(start, indent)
        return parse_mapping(start, indent)

    def parse_sequence(start: int, indent: int) -> tuple[list, int]:
        items: list = []
        index = start
        while index < len(lines):
            line_indent, content = lines[index]
            if line_indent < indent or not content.startswith("- "):
                break
            if line_indent > indent:
                raise AssertionError(f"unexpected indentation: {content!r}")
            item_text = content[2:].strip()
            index += 1
            if ":" in item_text and not item_text.startswith(("'", '"')):
                key, _, rest = item_text.partition(":")
                entry: dict = {}
                if rest.strip():
                    entry[key.strip()] = _unquote(rest)
                elif index < len(lines) and lines[index][0] > indent:
                    value, index = parse_block(index, lines[index][0])
                    entry[key.strip()] = value
                else:
                    entry[key.strip()] = None
                # Further keys of the same sequence entry are indented deeper.
                while index < len(lines) and lines[index][0] > indent:
                    child_indent, child = lines[index]
                    if child.startswith("- "):
                        break
                    ckey, _, crest = child.partition(":")
                    index += 1
                    if crest.strip():
                        entry[ckey.strip()] = _unquote(crest)
                    elif index < len(lines) and lines[index][0] > child_indent:
                        value, index = parse_block(index, lines[index][0])
                        entry[ckey.strip()] = value
                    else:
                        entry[ckey.strip()] = None
                items.append(entry)
            else:
                items.append(_unquote(item_text))
        return items, index

    def parse_mapping(start: int, indent: int) -> tuple[dict, int]:
        mapping: dict = {}
        index = start
        while index < len(lines):
            line_indent, content = lines[index]
            if line_indent < indent:
                break
            if line_indent > indent:
                raise AssertionError(f"unexpected indentation: {content!r}")
            key, sep, rest = content.partition(":")
            if not sep:
                raise AssertionError(f"expected a mapping entry: {content!r}")
            index += 1
            if rest.strip():
                mapping[key.strip()] = _unquote(rest)
            elif index < len(lines) and lines[index][0] > indent:
                value, index = parse_block(index, lines[index][0])
                mapping[key.strip()] = value
            else:
                mapping[key.strip()] = None
        return mapping, index

    tree, consumed = parse_block(0, lines[0][0])
    assert consumed == len(lines), "parser did not consume every line"
    return tree  # type: ignore[return-value]


@pytest.fixture(scope="module")
def compose_text() -> str:
    return COMPOSE_PATH.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def compose(compose_text: str) -> dict:
    return _parse_yaml_subset(compose_text)


@pytest.fixture(scope="module")
def garage_override() -> dict:
    return _parse_yaml_subset(GARAGE_OVERRIDE_PATH.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def unit_text() -> str:
    return UNIT_PATH.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def env_example() -> dict[str, str]:
    """``.env.example`` split into ``{NAME: value}`` for uncommented lines."""
    variables: dict[str, str] = {}
    for raw in ENV_EXAMPLE_PATH.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, _, value = line.partition("=")
        variables[name.strip()] = value.strip()
    return variables


@pytest.fixture(scope="module")
def env_example_text() -> str:
    """``.env.example`` as text, including its commented-out examples.

    A secret may legitimately appear *commented out* (that is how the template
    documents an optional value and how it shows an override form without
    activating it), so the "is this variable documented?" question and the "is
    this variable assigned?" question are asked of different views of the file.
    """
    return ENV_EXAMPLE_PATH.read_text(encoding="utf-8")


def _documented_names(text: str) -> set[str]:
    """Every ``STT_*`` variable name the template mentions, assigned or not.

    A secret is documented by a *commented-out* example, so the names are
    collected from the whole file by pattern rather than only from live
    assignments.
    """
    names = set(re.findall(r"\bSTT_[A-Z0-9_]+\b", text))
    # The trailing ``_FILE`` form (``STT_HUB_CLIENT_TOKEN_FILE``) documents the
    # base variable too; the coverage question is about the variable a
    # deployment sets, not about which form the template shows.
    for name in list(names):
        if name.endswith("_FILE"):
            names.add(name[: -len("_FILE")])
    names.discard("STT_")
    return names


def _commented_assignments(text: str) -> set[str]:
    """Names that appear in a commented-out assignment (``# NAME=...``)."""
    names: set[str] = set()
    for raw in text.splitlines():
        line = raw.strip()
        if not line.startswith("#"):
            continue
        body = line.lstrip("#").strip()
        if "=" not in body:
            continue
        name = body.partition("=")[0].strip()
        if name:
            names.add(name)
    return names


@pytest.fixture(scope="module")
def runbook() -> str:
    # The normative runbook lives in the internal archive (ADR-0002 keeps the
    # document's tests after archiving it). The public repository does not
    # publish internal archives, so every runbook-content test skips there.
    if not RUNBOOK_PATH.is_file():
        pytest.skip("internal archived runbook is not published in the public repository")
    return RUNBOOK_PATH.read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# 0. The artifacts exist, and the reader that inspects them actually works
# --------------------------------------------------------------------------- #


def test_every_work_package_artifact_exists():
    # RUNBOOK_PATH is intentionally absent from this check: the normative
    # runbook is an internal archived document that the public repository does
    # not publish (see the runbook fixture skip above).
    for path in (
        COMPOSE_PATH,
        GARAGE_OVERRIDE_PATH,
        UNIT_PATH,
        ENV_EXAMPLE_PATH,
    ):
        assert path.is_file(), f"missing WP8 artifact: {path}"


def test_the_yaml_reader_is_not_vacuous():
    """Guard against a reader that returns empty trees for everything.

    Without this, a parser that silently failed would make the structural
    assertions below pass on an empty document.
    """
    sample = (
        "name: demo\n"
        "# a comment\n"
        "services:\n"
        "  facade:\n"
        "    image: repo@sha256:abc\n"
        "    deploy:\n"
        "      replicas: 1\n"
        "      restart_policy:\n"
        "        condition: on-failure\n"
        "    ports:\n"
        '      - "127.0.0.1:8080:8080"\n'
        "    env:\n"
        '      A: "1"\n'
        "      B: two  # trailing comment\n"
    )
    tree = _parse_yaml_subset(sample)
    assert tree["name"] == "demo"
    assert set(tree["services"]) == {"facade"}
    facade = tree["services"]["facade"]
    assert facade["image"] == "repo@sha256:abc"
    assert facade["deploy"]["replicas"] == "1"
    assert facade["deploy"]["restart_policy"]["condition"] == "on-failure"
    assert facade["ports"] == ["127.0.0.1:8080:8080"]
    assert facade["env"] == {"A": "1", "B": "two"}


def test_the_compose_reader_finds_the_real_document(compose: dict):
    assert compose.get("services"), "compose parsed to no services"
    assert "facade" in compose["services"]


# --------------------------------------------------------------------------- #
# 1. compose.m1.yaml
# --------------------------------------------------------------------------- #

#: Names that would mean this file had started managing the execution plane.
FORBIDDEN_COMPOSE_SERVICE_NAMES = (
    "worker",
    "nyralei",
    "whisperx",
    "kafka",
    "zookeeper",
    "consumer",
    "consumer-group",
    "redis",
    "rabbitmq",
    "celery",
    "dlq",
    "scheduler",
    "beat",
    "garage",
    "minio",
    "postgres",
    "mysql",
)


def test_compose_defines_exactly_one_facade_service(compose: dict):
    services = compose["services"]
    assert list(services) == ["facade"], (
        "compose.m1.yaml must define exactly one service, the facade; found "
        f"{sorted(services)}"
    )


def test_compose_declares_no_execution_plane_service(compose: dict):
    """No Worker, no Kafka, no consumer, no second queue (task hard rule)."""
    for name in compose["services"]:
        lowered = str(name).lower()
        for forbidden in FORBIDDEN_COMPOSE_SERVICE_NAMES:
            assert forbidden not in lowered, (
                f"compose service {name!r} looks like execution-plane management "
                f"({forbidden!r}); M1 deployment must not manage the Worker, "
                "Kafka, a consumer or a second queue"
            )


def test_compose_mentions_no_worker_or_kafka_toggle(compose_text: str):
    """A comment may explain the boundary; no directive may cross it."""
    for token in ("kafka", "whisperx_worker", "consumer", "zookeeper"):
        for line in compose_text.splitlines():
            stripped = _strip_comment(line).strip()
            if not stripped:
                continue
            assert token not in stripped.lower(), (
                f"compose.m1.yaml carries a {token!r} directive: {line!r}"
            )


def test_compose_facade_is_pinned_to_one_replica(compose: dict):
    facade = compose["services"]["facade"]
    deploy = facade.get("deploy")
    assert isinstance(deploy, dict), "facade must declare a deploy: block pinning replicas"
    assert str(deploy.get("replicas")) == "1", (
        "facade deploy.replicas must be exactly 1 (M1 is single-process, "
        "single active dispatcher; PRD 1.1)"
    )
    assert "placement" not in deploy, (
        "no placement constraints: one replica on one host is the whole topology"
    )


def test_compose_never_uses_a_replica_or_scale_knob(compose: dict, compose_text: str):
    facade = compose["services"]["facade"]
    for key in ("scale", "replicas"):
        assert key not in facade, f"facade must not carry a top-level {key!r}"
    # ``--scale facade=N`` must not be suggested anywhere in the file.
    assert not re.search(r"--scale\s+facade", compose_text)


def test_compose_does_not_override_the_single_process_shape(compose: dict):
    facade = compose["services"]["facade"]
    assert "command" not in facade, (
        "the image entrypoint owns the process shape; a command: override could "
        "introduce --workers or drop run_dispatcher=True"
    )
    assert facade.get("environment", {}).get("STT_HUB_SINGLE_PROCESS") == "true"
    for variable in ("WEB_CONCURRENCY", "UVICORN_WORKERS"):
        assert variable not in facade.get("environment", {}), (
            f"{variable} must not be set: any value above 1 is refused at "
            "start-up, and setting it invites the multi-process mistake"
        )


def test_compose_keeps_secrets_in_files_not_inline(compose: dict, garage_override: dict):
    """Both files declare their secrets as files, and nothing inline.

    The base file declares the two tokens; the Garage override declares the one
    Garage document (M1-R3-002). A secret declared but supplied inline would be
    visible to `docker inspect`.
    """
    for label, document in (
        ("deploy/compose.m1.yaml", compose),
        ("deploy/compose.m1.garage.yaml", garage_override),
    ):
        facade = document["services"]["facade"]
        secrets = facade.get("secrets")
        assert secrets, f"{label} must mount its secrets as files, not as inline values"
        names = [
            entry if isinstance(entry, str) else entry.get("source") for entry in secrets
        ]
        assert names, f"{label} declares no secret source"
        declared = document.get("secrets", {})
        for name in names:
            assert name in declared, (
                f"{label}: secret {name!r} is not declared at the top level"
            )
            entry = declared[name]
            assert isinstance(entry, dict) and "file" in entry, (
                f"{label}: secret {name!r} must come from a file (docker/compose "
                "secret), not from an inline value"
            )


def test_compose_binds_only_the_state_directory_writable(compose: dict, compose_text: str):
    facade = compose["services"]["facade"]
    volumes = facade.get("volumes")
    assert volumes, "the facade needs its durable state directory"
    mounts = [v if isinstance(v, dict) else {"source": str(v).split(":")[0]} for v in volumes]
    for mount in mounts:
        assert "docker.sock" not in str(mount.get("source", "")), (
            "the facade must never mount the docker socket: it does not manage "
            "any other service"
        )
    # The reader returns scalars as strings (it does not interpret YAML types),
    # so a boolean directive is compared to "true".
    assert str(facade.get("read_only")).lower() == "true", (
        "the container root filesystem should be read-only; only the state "
        "directory (and tmpfs /tmp) is writable"
    )
    assert compose_text.count("read_only: true") == 1


def test_compose_healthcheck_uses_liveness_not_readiness(compose: dict):
    """``/readyz`` gates on upstream reachability; restarting on it loops."""
    facade = compose["services"]["facade"]
    healthcheck = facade.get("healthcheck")
    assert isinstance(healthcheck, dict), "facade must declare a healthcheck"
    test = healthcheck["test"]
    joined = " ".join(test) if isinstance(test, list) else str(test)
    assert "/healthz" in joined, "the container healthcheck must probe liveness"
    assert "/readyz" not in joined, (
        "do not drive the container restart policy from /readyz: a brief "
        "upstream outage removes the instance from rotation by design "
        "(docs/evidence/m1/wp4.md ruling 6)"
    )


def test_compose_images_are_pinned_by_digest_not_by_latest(compose: dict):
    facade = compose["services"]["facade"]
    image = str(facade["image"])
    assert "@sha256:" in image or re.search(r"@[0-9a-f]{40}\b", image), (
        f"facade image must be pinned by digest or commit, got {image!r}"
    )
    assert ":latest" not in image and not image.endswith(":latest")
    for line in image.splitlines():
        assert "latest" not in line.lower(), "a floating tag is not a pin"


def test_compose_does_not_restate_garage_binding_or_tailscale(compose_text: str):
    """Garage's localhost binding / Tailscale exposure belongs to Garage.

    Comments in the file explain *that* this facade does not touch Garage's
    exposure; the directives must not actually touch it.
    """
    directives = _yaml_directive_text(compose_text).lower()
    assert "tailscale" not in directives
    assert "network_mode" not in directives, (
        "joining another service's network namespace (e.g. Garage's) is how "
        "this file would start managing it"
    )
    assert "network" not in directives.split("\n")[0]


def test_compose_encodes_the_prd_required_variables(compose: dict):
    """The deployment unit must set the required PRD section 9 variables.

    Secrets are asserted in their ``_FILE`` form, not as inline values: the
    compose deployment reaches every credential through a mounted docker secret
    (see ``test_compose_passes_no_secret_as_an_environment_value``), so
    ``STT_HUB_CLIENT_TOKEN`` is expected to be *absent* and
    ``STT_HUB_CLIENT_TOKEN_FILE`` present. Asserting the secret variable here
    would re-introduce exactly the leak this remediation removed.

    The Garage credential ``_FILE`` entries are deliberately **not** listed: the
    base file must name no Garage path at all (M1-R3-002), and
    ``test_the_garage_override_adds_the_credential_paths`` asserts the override
    that does.
    """
    environment = compose["services"]["facade"]["environment"]
    for variable in (
        "STT_HUB_SINGLE_PROCESS",
        "STT_HUB_DB",
        "STT_HUB_STORAGE",
        "STT_HUB_NYRALEI_BASE_URL",
        "STT_HUB_NYRALEI_VERSION",
        "STT_HUB_GARAGE_MODE",
        "STT_HUB_DISPATCH_MAX_ATTEMPTS",
        "STT_HUB_RECONCILE_INTERVAL_SECONDS",
        "STT_HUB_OUTBOX_PROCESSING_STALE_SECONDS",
        # Secret indirections: the compose file carries the *path*, not the value.
        "STT_HUB_CLIENT_TOKEN_FILE",
        "STT_HUB_NYRALEI_TOKEN_FILE",
    ):
        assert variable in environment, f"compose is missing {variable}"


def test_the_base_compose_declares_and_names_no_garage_material(compose: dict):
    """M1-R3-002: shape (a) must not require, declare or mount Garage material.

    Garage is an optional capability, so the base artifact must render and start
    on a host that has no Garage credential file, and the base service must not
    carry a secret mount whose file does not exist there.
    """
    facade = compose["services"]["facade"]
    declared = {
        entry if isinstance(entry, str) else entry.get("source")
        for entry in facade.get("secrets") or []
    }
    assert "stt_hub_garage_secret" not in declared, (
        "the base Compose service must not mount the Garage secret"
    )
    assert "stt_hub_garage_secret" not in set(compose.get("secrets") or {}), (
        "the base Compose file must not declare the Garage secret"
    )
    assert set(compose.get("secrets") or {}) == {
        "stt_hub_client_token",
        "stt_hub_nyralei_token",
    }
    environment = facade["environment"]
    for key in (
        "STT_HUB_GARAGE_ACCESS_KEY_FILE",
        "STT_HUB_GARAGE_SECRET_KEY_FILE",
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
    ):
        assert key not in environment, (
            f"the base Compose file must not name {key}: a Garage path in the "
            "base shape points at a mount that shape (a) never creates"
        )
    # The endpoint and bucket stay, as plain pass-throughs: an operator reading
    # the base file must be able to see which switch turns the capability on.
    for key in ("STT_HUB_GARAGE_ENDPOINT", "STT_HUB_GARAGE_BUCKET"):
        assert key in environment, f"the base Compose file must document {key}"


def test_the_garage_override_adds_the_mount_and_the_credential_paths(
    garage_override: dict,
):
    """The override is the only place Garage material is declared or mounted."""
    facade = garage_override["services"]["facade"]
    mounted = {
        entry if isinstance(entry, str) else entry.get("source")
        for entry in facade.get("secrets") or []
    }
    assert mounted == {"stt_hub_garage_secret"}, (
        f"the Garage override must add exactly the Garage mount; got {mounted}"
    )
    declared = garage_override.get("secrets") or {}
    assert set(declared) == {"stt_hub_garage_secret"}
    entry = declared["stt_hub_garage_secret"]
    assert isinstance(entry, dict) and "file" in entry
    environment = facade["environment"]
    for key in (
        "STT_HUB_GARAGE_ENDPOINT",
        "STT_HUB_GARAGE_BUCKET",
        "STT_HUB_GARAGE_ACCESS_KEY_FILE",
        "STT_HUB_GARAGE_SECRET_KEY_FILE",
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
    ):
        assert key in environment, f"the Garage override is missing {key}"
    for key in (
        "STT_HUB_GARAGE_ACCESS_KEY_FILE",
        "STT_HUB_GARAGE_SECRET_KEY_FILE",
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
    ):
        assert "stt_hub_garage_secret" in environment[key]
    # The override adds no service: it decorates the one the base file declares.
    assert list(garage_override["services"]) == ["facade"]


def test_the_garage_override_defines_no_execution_plane_service(garage_override: dict):
    """An override is a tempting place to smuggle in a second deployable unit."""
    for name in garage_override["services"]:
        lowered = str(name).lower()
        for forbidden in FORBIDDEN_COMPOSE_SERVICE_NAMES:
            assert forbidden not in lowered, (
                f"the Garage override defines service {name!r}"
            )
    facade = garage_override["services"]["facade"]
    for key in ("scale", "replicas"):
        assert key not in facade, f"the override must not carry a {key!r} knob"


def test_compose_uses_only_placeholder_hosts(compose_text: str):
    """No address of a real deployment target may be baked into the artifact.

    ``127.0.0.1`` is allowed: it is the loopback literal a service must bind on
    its own host, and it names no deployment target. Every other literal address
    is refused.
    """
    addresses = set(re.findall(r"\b\d{1,3}(?:\.\d{1,3}){3}\b", compose_text))
    assert addresses <= {"127.0.0.1"}, (
        f"compose.m1.yaml contains a literal address {sorted(addresses)}; "
        "deployment targets come from the environment"
    )
    for host in re.findall(r"https?://([A-Za-z0-9._-]+)", compose_text):
        assert host.endswith((".invalid", ".example", ".test", ".localhost")) or host == (
            "127.0.0.1"
        ), f"compose.m1.yaml names a real host {host!r}; use a placeholder"


# --------------------------------------------------------------------------- #
# 2. deploy/systemd/stt-hub.service
# --------------------------------------------------------------------------- #


def _unit_directives(unit_text: str) -> dict[str, list[str]]:
    directives: dict[str, list[str]] = {}
    for raw in unit_text.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", ";", "[")):
            continue
        key, _, value = line.partition("=")
        directives.setdefault(key.strip(), []).append(value.strip())
    return directives


def _unit_sections(unit_text: str) -> list[str]:
    """Every real section header in a unit file, ignoring commented-out lines.

    ``[Service]`` appearing inside a ``#`` comment is documentation, not a
    section: counting raw occurrences would make an explanatory comment look
    like a second service. systemd itself ignores comment lines, so the test
    must too.
    """
    return [
        line.strip()
        for line in unit_text.splitlines()
        if line.strip().startswith("[") and not line.strip().startswith("#")
    ]


def test_unit_is_a_single_service_not_a_template(unit_text: str):
    directives = _unit_directives(unit_text)
    sections = _unit_sections(unit_text)
    assert sections.count("[Service]") == 1, (
        f"the unit declares {sections.count('[Service]')} service sections; "
        "M1 runs exactly one facade service"
    )
    assert sections[0] == "[Unit]"
    # `LoadCredential` is a service-section directive: putting it in `[Unit]`
    # makes systemd ignore it, which is how the client token would silently go
    # missing. The section layout is asserted rather than assumed.
    for directive in ("LoadCredential", "EnvironmentFile", "ExecStart"):
        assert directives.get(directive), f"the unit is missing {directive}="
    service_start = unit_text.index("[Service]")
    service_end = (
        unit_text.index("[Install]") if "[Install]" in unit_text else len(unit_text)
    )
    service_body = unit_text[service_start:service_end]
    assert "LoadCredential=" in service_body, (
        "LoadCredential must be inside the service section; systemd ignores it "
        "in [Unit] and the service then starts without a client token"
    )
    # A template unit (`stt-hub@.service`) or a `%i` reference is exactly how a
    # second instance gets started by accident.
    assert "@" not in UNIT_PATH.name
    assert "%i" not in unit_text
    # `Wants=network-online.target` is fine and expected; what must not exist is
    # a dependency on a *unit file*, which is how this unit would acquire
    # responsibility for the execution plane.
    for edge in (
        directives.get("Wants", []) + directives.get("After", []) + directives.get("Requires", [])
    ):
        for target in edge.split():
            assert target.endswith((".target", ".socket", ".mount")), (
                f"the unit depends on {target!r}; M1's facade unit must only "
                "order itself against system targets, never against a worker or "
                "execution-plane service"
            )
    assert "PartOf" not in directives and "BindsTo" not in directives


def test_unit_runs_exactly_one_worker(unit_text: str):
    directives = _unit_directives(unit_text)
    exec_start = directives.get("ExecStart")
    assert exec_start, "the unit must declare an ExecStart"
    line = exec_start[0]
    assert "uvicorn" in line
    assert re.search(r"--workers[= ]1\b", line), (
        "ExecStart must pin --workers 1: M1 is single-process by design"
    )
    assert "--reload" not in line, "--reload spawns a supervisor; never in a unit"
    assert "gunicorn" not in line
    # Setting either variable would invite the multi-process mistake; a value
    # above 1 is a start-up refusal, not a tuning knob (see config.py).
    for variable in ("WEB_CONCURRENCY", "UVICORN_WORKERS"):
        for directive in _directive_lines(unit_text):
            assert not directive.startswith(f"{variable}="), (
                f"{variable} must not be set in the unit"
            )
            assert f"Environment={variable}" not in directive


def test_unit_and_its_comments_agree_that_multi_process_is_refused(unit_text: str):
    assert "WEB_CONCURRENCY" in unit_text and "UVICORN_WORKERS" in unit_text, (
        "the unit should name the two refused variables so an operator who "
        "copies a generic uvicorn unit file knows why it fails"
    )
    assert "STT_HUB_SINGLE_PROCESS" in unit_text


def test_unit_binds_loopback_and_sets_the_state_working_directory(unit_text: str):
    directives = _unit_directives(unit_text)
    line = directives["ExecStart"][0]
    assert re.search(r"--host\s+127\.0\.0\.1", line), (
        "bind loopback and let the TLS terminator in front of it publish the port"
    )
    assert directives.get("WorkingDirectory") == ["/var/lib/stt-hub"]
    assert directives.get("User") and directives.get("Group"), (
        "the service must not run as root"
    )
    assert directives["User"] != ["root"] and directives["Group"] != ["root"]


def test_unit_injects_secrets_as_files_with_mode_0600(unit_text: str):
    directives = _unit_directives(unit_text)
    env_files = directives.get("EnvironmentFile", [])
    assert env_files, (
        "configuration (and the secrets systemd cannot express as credentials) "
        "must arrive through an EnvironmentFile"
    )
    for entry in env_files:
        # A leading '-' makes the file optional; a missing secret file must fail
        # the start rather than produce a facade with no token.
        assert not entry.startswith("-"), (
            "EnvironmentFile must not be optional: a missing secret file has to "
            "fail the start-up"
        )
    credentials = directives.get("LoadCredential", [])
    assert credentials, (
        "the client token should use LoadCredential so it never enters the "
        "process environment"
    )
    assert any("stt_hub_client_token" in entry for entry in credentials)
    # The documented file modes are asserted against the runbook, which is where
    # the operator sets them (units cannot chmod their own secret files). The
    # runbook is an internal archived document, so this cross-check only runs
    # where it is published; the unit's own assertions always run.
    if RUNBOOK_PATH.is_file():
        runbook = RUNBOOK_PATH.read_text(encoding="utf-8")
        assert "0600" in runbook
        assert re.search(r"chmod\s+0600", runbook), (
            "the runbook must tell the operator the exact mode to apply to the "
            "secret files"
        )
        assert "EnvironmentFile" in runbook and "LoadCredential" in runbook


def test_unit_declares_a_restart_policy(unit_text: str):
    directives = _unit_directives(unit_text)
    assert directives.get("Restart") in (["on-failure"], ["always"])
    assert directives.get("RestartSec"), "a restart delay is required"
    assert directives.get("StartLimitBurst"), (
        "a crash loop must become visible instead of forking forever"
    )
    assert directives.get("TimeoutStopSec"), (
        "the dispatcher/cleanup threads need a bounded stop window"
    )


def test_unit_splits_read_only_and_writable_paths(unit_text: str):
    directives = _unit_directives(unit_text)
    assert directives.get("ProtectSystem") == ["strict"], (
        "the whole filesystem should be read-only except the declared paths"
    )
    writable = " ".join(directives.get("ReadWritePaths", []))
    assert writable, "the state directory must be the declared writable path"
    assert "ProtectHome" in directives
    assert directives.get("NoNewPrivileges") == ["true"]
    private_tmp = directives.get("PrivateTmp", ["false"])[0]
    assert private_tmp == "true"
    # Anything writable that is not the state directory would be state outside
    # the backed-up tree.
    for path in writable.split():
        assert path.startswith("/var/lib/stt-hub"), (
            f"{path} is writable but is not the facade state directory"
        )


def test_unit_hardening_and_umask(unit_text: str):
    directives = _unit_directives(unit_text)
    assert directives.get("UMask") == ["0077"], (
        "SQLite files and artifacts must be private to the service account by "
        "construction"
    )
    for key in (
        "PrivateDevices",
        "ProtectKernelTunables",
        "ProtectKernelModules",
        "RestrictRealtime",
        "LockPersonality",
        "SystemCallArchitectures",
    ):
        assert key in directives, f"missing hardening directive {key}"


def test_unit_does_not_manage_the_execution_plane(unit_text: str):
    """No directive may name the Worker, Kafka, Garage or the GPU host.

    Comments may (and do) explain the boundary; the directives must not cross
    it. ``--workers 1`` is the facade's own uvicorn flag and is allowed - the
    forbidden strings are the ones that would mean *managing* something else.
    """
    for directive in _directive_lines(unit_text):
        lowered = directive.lower()
        # `--workers` is this unit's own flag; strip it before looking for a
        # reference to an execution-plane process.
        probe = lowered.replace("--workers 1", "").replace("--workers=1", "")
        for token in ("kafka", "whisperx", "worker", "garage", "4070", "cuda"):
            assert token not in probe, (
                f"the unit must not manage the execution plane; found {directive!r}"
            )
    assert "ExecStartPre" not in unit_text and "ExecStopPost" not in unit_text


# --------------------------------------------------------------------------- #
# 3. .env.example
# --------------------------------------------------------------------------- #


def _config_env_names() -> set[str]:
    """Every ``STT_*`` variable name ``src/stt_hub/config.py`` reads.

    Extracted from the source with :mod:`ast` rather than by importing the
    module, so the check is about the *frozen* variable list as written, not
    about whatever the module happens to expose at runtime.
    """
    tree = ast.parse(CONFIG_PATH.read_text(encoding="utf-8"))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant):
            value = node.value.value
            if isinstance(value, str) and value.startswith("STT_"):
                names.add(value)
    assert names, "could not extract any STT_* variable names from config.py"
    return names


#: Variables the WP8 task book requires in ``.env.example`` even though no M1
#: code path reads them yet (PRD section 9 Extended list).
TASK_REQUIRED_EXTRA_VARIABLES = {
    "STT_OPENAI_SYNC_ENABLED",
}


def test_env_example_covers_every_variable_config_reads(
    env_example_text: str,
) -> None:
    """Every variable the source reads is at least *documented* in the template.

    "Documented" includes a commented-out example, which is deliberately how the
    template shows the secret variables: a live assignment for a secret would
    outrank the `_FILE`/credential sources and break rotation (see
    `test_env_example_never_assigns_a_secret_variable` below). So this check is
    about coverage of the variable *names*, while the assignment rule is a
    separate, stricter assertion.
    """
    documented = _documented_names(env_example_text)
    missing = sorted(_config_env_names() - documented)
    assert not missing, f".env.example does not document variables read by config.py: {missing}"


def test_env_example_covers_the_task_book_variable_list(env_example_text: str) -> None:
    documented = _documented_names(env_example_text)
    required = {
        # PRD section 9 core list.
        "STT_HUB_CLIENT_TOKEN",
        "STT_HUB_DB",
        "STT_HUB_STORAGE",
        "STT_HUB_NYRALEI_BASE_URL",
        "STT_HUB_NYRALEI_TOKEN",
        "STT_HUB_NYRALEI_VERSION",
        "STT_HUB_NYRALEI_TIMEOUT_SECONDS",
        "STT_HUB_MAX_UPLOAD_BYTES",
        "STT_HUB_MAX_URL_BYTES",
        "STT_HUB_DISPATCH_INTERVAL_SECONDS",
        "STT_HUB_UNCERTAINTY_TTL_SECONDS",
        "STT_HUB_INPUT_RETENTION_DAYS",
        "STT_HUB_RESULT_RETENTION_DAYS",
        "STT_HUB_ALLOWED_SOURCE_HOSTS",
        "STT_HUB_GARAGE_ENDPOINT",
        "STT_HUB_GARAGE_BUCKET",
        "STT_HUB_SINGLE_PROCESS",
        # WP3b / WP5 / WP7 additions named by the task book.
        "STT_HUB_GARAGE_MODE",
        "STT_HUB_GARAGE_REGION",
        "STT_HUB_GARAGE_PRESIGN_TTL_SECONDS",
        "STT_HUB_GARAGE_PATH_STYLE",
        "STT_HUB_GARAGE_ACCESS_KEY",
        "STT_HUB_GARAGE_SECRET_KEY",
        "STT_HUB_GARAGE_SESSION_TOKEN",
        "STT_HUB_SOURCE_CONNECT_TIMEOUT_SECONDS",
        "STT_HUB_SOURCE_TIMEOUT_SECONDS",
        "STT_HUB_DEFAULT_MODEL",
        "STT_HUB_DISPATCH_MAX_ATTEMPTS",
        "STT_HUB_RECONCILE_INTERVAL_SECONDS",
        "STT_HUB_OUTBOX_PROCESSING_STALE_SECONDS",
        "STT_OPENAI_SYNC_ENABLED",
        "STT_HUB_CLIENT_ID",
    }
    missing = sorted(required - documented)
    assert not missing, f".env.example does not document required variables: {missing}"


#: Variables that carry credential material. A *live* assignment for any of
#: these in the tracked systemd template is the M1-R2-001 defect: it outranks
#: `_FILE` and `$CREDENTIALS_DIRECTORY`, so it shadows `LoadCredential` and the
#: documented rotation restarts with the old effective token.
SECRET_ASSIGNMENT_VARIABLES = (
    "STT_HUB_CLIENT_TOKEN",
    "STT_HUB_NYRALEI_TOKEN",
    "STT_HUB_GARAGE_ACCESS_KEY",
    "STT_HUB_GARAGE_SECRET_KEY",
    "STT_HUB_GARAGE_SESSION_TOKEN",
)


def test_env_example_never_assigns_a_secret_variable(env_example: dict[str, str]) -> None:
    """The tracked template must assign **no** secret value, not even a placeholder.

    This is the assertion M1-R2-001 turns on. The runbook installs this exact
    file as the unit's `EnvironmentFile` and the unit supplies the client token
    through `LoadCredential`; a direct `STT_HUB_CLIENT_TOKEN=` line here would
    win over the credential, and `systemctl restart` after a token rotation
    would come back up with the *old* token while reporting success.

    "Not even a placeholder": the defect is the *precedence*, not the value, so
    a `REPLACE_WITH_...` placeholder is exactly as harmful as a real token.
    """
    for variable in SECRET_ASSIGNMENT_VARIABLES:
        assert variable not in env_example, (
            f"{ENV_EXAMPLE_PATH.name} assigns {variable}. A direct assignment "
            "outranks <VAR>_FILE and $CREDENTIALS_DIRECTORY, so it shadows the "
            "unit's LoadCredential and makes token rotation ineffective. "
            "Document the variable as a commented-out example instead."
        )


def test_env_example_never_assigns_an_empty_value(env_example: dict[str, str]) -> None:
    """An optional value is expressed by omission, never by `NAME=`.

    An empty assignment is not a legal way to say "unset": `read_env_file`
    refuses it (a deployment that wants the default should omit the line), so a
    template containing one is a file the documented systemd deployment cannot
    load at all.
    """
    empty = sorted(name for name, value in env_example.items() if not value.strip())
    assert not empty, (
        f"{ENV_EXAMPLE_PATH.name} contains empty assignments: {empty}. Represent "
        "an optional value by omitting the line or commenting it out."
    )


def test_env_example_is_directly_loadable_by_the_production_parser(
    env_example_text: str,
) -> None:
    """The installed template must parse with the *production* parser.

    Not a string check: `read_env_file` is the function `stt_hub.asgi` uses to
    load `STT_HUB_ENV_FILE`, and it refuses unknown keys, duplicate keys,
    NUL bytes and empty values. Parsing the real artifact is what proves the
    file the runbook installs as `/etc/stt-hub/stt-hub.env` is loadable.
    """
    from stt_hub.secrets import read_env_file

    values = read_env_file(ENV_EXAMPLE_PATH)
    assert values, "the template parsed to no assignments"
    for variable in SECRET_ASSIGNMENT_VARIABLES:
        assert variable not in values
    # The non-secret configuration the systemd deployment depends on is present.
    assert values["STT_HUB_SINGLE_PROCESS"] == "true"
    assert values["STT_HUB_DB"].startswith("/var/lib/stt-hub")


def test_env_example_never_mentions_a_multi_process_variable(env_example: dict[str, str]):
    for variable in ("WEB_CONCURRENCY", "UVICORN_WORKERS"):
        assert variable not in env_example, (
            f"{variable} must not be offered as a configuration knob"
        )


def test_env_example_placeholder_values_are_not_secrets(env_example: dict[str, str]):
    """Pattern-detect real credentials: long random strings and key shapes."""
    # A pinned commit sha is a public identifier, not a credential; the template
    # shows it as an all-zero placeholder.
    version_like = {"STT_HUB_NYRALEI_VERSION"}
    for name, value in env_example.items():
        if not value or name in version_like:
            continue
        # A real token/secret of any common shape is long, high-entropy and not
        # an obvious word. Placeholders are words, dots or zero-filled.
        if re.fullmatch(r"[A-Za-z0-9+/=_-]{32,}", value):
            assert "REPLACE" in value.upper(), (
                f"{name} looks like a real credential (long opaque value)"
            )
        assert not re.match(r"^(sk|ghp|xox[baprs]|AKIA|ASIA)[-_A-Za-z0-9]{8,}$", value), (
            f"{name} looks like a real API key"
        )
        assert "-----BEGIN" not in value, f"{name} contains private key material"
        assert not value.startswith(("Bearer ", "Basic ", "Token ")), (
            f"{name} contains an authorization header value"
        )


def test_env_example_version_pin_is_an_obvious_placeholder(env_example: dict[str, str]):
    value = env_example["STT_HUB_NYRALEI_VERSION"]
    assert set(value) <= {"0", "R", "E", "P", "L", "A", "C", "_"}, (
        "the version pin placeholder must be obviously non-real (all zeros or "
        "REPLACE_...), never a commit sha that could be mistaken for an audited pin"
    )


def test_env_example_has_no_presigned_url_or_signature(env_example: dict[str, str]):
    for name, value in env_example.items():
        assert not re.search(r"[?&](X-Amz-|Signature=)", value), (
            f"{name} looks like a presigned URL"
        )
        assert "Expires=" not in value and "AWSAccessKeyId=" not in value


def test_env_example_hosts_are_placeholders(env_example: dict[str, str]):
    for name, value in env_example.items():
        for host in re.findall(r"https?://([A-Za-z0-9._-]+)", value):
            assert host.endswith((".invalid", ".example", ".test", ".localhost")), (
                f"{name} names a real host {host!r}"
            )
        assert not re.search(r"\b\d{1,3}(?:\.\d{1,3}){3}\b", value), (
            f"{name} contains a literal address"
        )


def test_env_example_paths_are_generic(env_example: dict[str, str]):
    """No home directory, no user name, no provider-specific mount path."""
    for name, value in env_example.items():
        assert not value.startswith("/home/") and "/home/" not in value, (
            f"{name} names a real home directory"
        )
        assert "/Users/" not in value and not value.startswith("~/")
        assert not re.search(r"/(srv|opt|mnt)/[A-Za-z0-9._-]+/[A-Za-z0-9._-]+", value) or (
            value.startswith(("/var/lib/stt-hub", "/etc/stt-hub"))
        ), f"{name} names a deployment-specific path: {value!r}"


def test_env_example_does_not_carry_internal_information(env_example: dict[str, str]):
    forbidden = ("tailscale", "ts.net", "corp", "internal.", "intranet", "vpn")
    for name, value in env_example.items():
        lowered = value.lower()
        for token in forbidden:
            assert token not in lowered, f"{name} carries internal information ({token})"


def test_env_example_declares_itself_value_free(env_example: dict[str, str]):
    text = ENV_EXAMPLE_PATH.read_text(encoding="utf-8")
    assert "PLACEHOLDER" in text.upper() or "REPLACE" in text.upper(), (
        ".env.example must say that its values are placeholders"
    )
    # Documentation of the 0600 requirement belongs in the template itself.
    assert "0600" in text


# --------------------------------------------------------------------------- #
# 4. docs/m1/runbook.md
# --------------------------------------------------------------------------- #

#: (section description, regex that must match the runbook)
REQUIRED_RUNBOOK_SECTIONS = (
    ("deployment steps", r"(?i)^#{2,3}\s+.*deploy"),
    ("secret injection", r"(?i)secret injection|injecting secrets|##\s*3\..*secret"),
    ("secret rotation", r"(?i)rotat"),
    ("single-process constraint", r"(?i)single-process rule|single process with one active dispatcher"),
    ("rejecting extra workers/replicas", r"(?i)WEB_CONCURRENCY"),
    ("SQLite backup", r"(?i)\.backup\b|online backup"),
    ("SQLite restore", r"(?i)^#{2,3}\s+.*restore|###\s*[\d.]*\s*restore"),
    ("backup integrity verification", r"(?i)integrity_check"),
    ("migration failure handling", r"(?i)migration (failure|failed)"),
    ("no half-migrated schema", r"(?i)half-migrated"),
    ("schema-compatible rollback", r"(?i)roll(ing)? back to a schema-compatible"),
    ("version/digest pin check", r"(?i)pin"),
    ("readyz semantics", r"(?i)/readyz"),
    ("traffic removal risk", r"(?i)ruling 6|remov\w+ (this facade |the instance )?from rotation|traffic-removal"),
    ("cleanup behaviour", r"(?i)retention|cleanup"),
    ("high water behaviour", r"(?i)high water"),
    ("logs location", r"(?i)journalctl"),
    ("metrics location", r"(?i)/metrics"),
    ("upstream unavailable troubleshooting", r"(?i)upstream unavailable"),
    ("submit uncertainty troubleshooting", r"(?i)uncertainty"),
    ("garage presign rejection troubleshooting", r"(?i)presign"),
    ("disk high water troubleshooting", r"(?i)storage_full"),
)


@pytest.mark.parametrize(
    "description,pattern",
    REQUIRED_RUNBOOK_SECTIONS,
    ids=[item[0].replace(" ", "-") for item in REQUIRED_RUNBOOK_SECTIONS],
)
def test_runbook_covers_required_operation(runbook: str, description: str, pattern: str):
    assert re.search(pattern, runbook, re.MULTILINE), (
        f"runbook does not cover {description} (pattern {pattern!r})"
    )


def test_runbook_documents_the_upstream_blip_traffic_removal(runbook: str):
    assert "docs/evidence/m1/wp4.md" in runbook, (
        "the readiness ruling that makes upstream reachability a gate must be "
        "cited so an operator can read the original decision"
    )
    lowered = runbook.lower()
    assert "rotation" in lowered and "upstream" in lowered
    assert "failure threshold" in lowered or "unhealthy threshold" in lowered, (
        "the runbook must name the load-balancer knob that mitigates the hazard"
    )


def test_runbook_documents_no_half_migration_and_refusal(runbook: str):
    lowered = runbook.lower()
    assert "refuses start-up" in lowered or "refuses start" in lowered
    assert "rolls back together" in lowered or "rolls back" in lowered
    assert "never edit `schema_meta` by hand" in lowered or "never edit schema_meta" in lowered


def test_runbook_documents_backup_api_and_restore_verification(runbook: str):
    assert "sqlite3" in runbook and ".backup" in runbook
    assert "PRAGMA integrity_check" in runbook
    assert "PRAGMA foreign_key_check" in runbook
    assert "sha256sum -c" in runbook, "restore must verify the storage manifest"
    assert "storage.sha256" in runbook


def test_runbook_documents_token_rotation_via_ensure_client(runbook: str):
    assert "ensure_client" in runbook, (
        "rotation works because start-up rewrites the client's token hash in "
        "place; the runbook must say so"
    )
    assert "sha256" in runbook
    assert "0600" in runbook


def test_runbook_documents_the_single_process_verification(runbook: str):
    assert "MainPID" in runbook or "systemctl show" in runbook
    assert "STT_HUB_SINGLE_PROCESS" in runbook
    assert "WEB_CONCURRENCY" in runbook and "UVICORN_WORKERS" in runbook, (
        "the runbook must name both refused variables"
    )
    assert "DispatcherAlreadyRunningError" in runbook or "non-blocking" in runbook


def test_runbook_does_not_promise_exactly_once(runbook: str):
    lowered = runbook.lower()
    assert "at-least-once" in lowered
    assert "exactly-once" not in lowered or "does not promise exactly-once" in lowered


def test_runbook_contains_no_real_value(runbook: str):
    """The runbook is tracked documentation: no address, no credential, no URL.

    ``127.0.0.1`` is allowed for the same reason as in the compose file: it is
    the loopback literal a properly deployed service binds on its own host.
    """
    addresses = set(re.findall(r"\b\d{1,3}(?:\.\d{1,3}){3}\b", runbook))
    assert addresses <= {"127.0.0.1"}, (
        f"the runbook contains a literal address {sorted(addresses)}"
    )
    for host in re.findall(r"https?://([A-Za-z0-9._-]+)", runbook):
        assert host.endswith((".invalid", ".example", ".test", ".localhost")) or host == (
            "127.0.0.1"
        ), f"the runbook names a real host {host!r}"
    assert not re.search(r"[?&](X-Amz-|Signature=)", runbook)
    assert not re.search(r"^(sk|ghp|xox[baprs]|AKIA)[-_A-Za-z0-9]{8,}$", runbook, re.M)
    assert "-----BEGIN" not in runbook
    # "tailscale" appears only in the sentence that forbids naming one; what must
    # not appear is an actual Tailscale/MagicDNS host name.
    assert not re.search(r"[A-Za-z0-9-]+\.ts\.net\b", runbook), (
        "the runbook names a Tailscale host"
    )
    assert "100." not in runbook, "the runbook contains a CGNAT/Tailscale address"
    assert not re.search(r"(?i)(intranet|corp\.|internal\.)", runbook), (
        "the runbook names internal infrastructure"
    )
    assert "/home/" not in runbook and "/Users/" not in runbook, (
        "the runbook names a real home directory"
    )


def test_runbook_does_not_claim_a_deployment_was_performed(runbook: str):
    lowered = runbook.lower()
    assert "artifacts" in lowered, (
        "the runbook must be explicit that these are artifacts for an operator, "
        "not a record of a deployment this work package performed"
    )
    assert "nothing in this section has been executed" in lowered, (
        "the deployment section must state that no deployment action was run"
    )
    # A runbook that reported a successful deployment would be evidence of a
    # forbidden action, not documentation.
    for claim in ("deployment succeeded", "deployed successfully", "we deployed"):
        assert claim not in lowered, f"the runbook claims an action was taken: {claim!r}"


# --------------------------------------------------------------------------- #
# 5. Repository hygiene for the new artifacts
# --------------------------------------------------------------------------- #


def test_env_example_is_tracked_and_dotenv_files_remain_ignored():
    """``.env`` stays ignored while ``.env.example`` stays committed."""
    result = subprocess.run(
        ["git", "check-ignore", "--no-index", "-q", ".env.example"],
        cwd=REPO_ROOT,
        capture_output=True,
    )
    assert result.returncode != 0, ".env.example must not be gitignored"
    result = subprocess.run(
        ["git", "check-ignore", "--no-index", "-q", ".env"],
        cwd=REPO_ROOT,
        capture_output=True,
    )
    assert result.returncode == 0, "a real .env must stay ignored"


def test_deployment_artifacts_do_not_reference_secret_material_by_content():
    """None of the artifacts may embed a credential-shaped literal."""
    # RUNBOOK_PATH is internal archived material, not published here; the
    # scan covers every deployment artifact the public repository ships.
    for path in (COMPOSE_PATH, UNIT_PATH, ENV_EXAMPLE_PATH):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"AKIA[0-9A-Z]{16}", text), f"{path} contains an access key id"
        assert not re.search(r"-----BEGIN [A-Z ]*PRIVATE KEY-----", text)
        assert not re.search(r"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.", text), (
            f"{path} contains a JWT-shaped literal"
        )


# --------------------------------------------------------------------------- #
# 6. The required/optional secret contract (M1-R2-002)
# --------------------------------------------------------------------------- #
#
# One coherent design, implemented once in `secrets.load_secret(required=...)`
# and consumed by `Settings.from_env`:
#
#   * a REQUIRED secret must resolve to a non-empty value from some source; a
#     multi-key document that does not name it is a refusal;
#   * an OPTIONAL secret resolves to "unset" when nothing supplies it, and for a
#     multi-key document that includes the key simply being omitted.
#
# These tests assert the contract through the loader *and* through the
# settings-level behavior a deployment observes.


def _garage_document(tmp_path: Path, **variables: str) -> Path:
    path = tmp_path / "garage.secret"
    path.write_text(
        "".join(f"{name}={value}\n" for name, value in variables.items()),
        encoding="utf-8",
    )
    return path


def test_the_garage_session_token_is_optional_in_a_multi_key_document(
    tmp_path: Path,
) -> None:
    """A documented two-key Garage file must resolve, not raise.

    This is the M1-R2-002 reproduction: the session token is optional, so a
    document that omits it is the ordinary long-lived-credential deployment.
    """
    from stt_hub.secrets import load_secret

    document = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
    )
    env = {
        "STT_HUB_GARAGE_ACCESS_KEY_FILE": str(document),
        "STT_HUB_GARAGE_SECRET_KEY_FILE": str(document),
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE": str(document),
    }
    assert load_secret("STT_HUB_GARAGE_ACCESS_KEY", env) == "<garage-fixture-key-b>"
    assert load_secret("STT_HUB_GARAGE_SECRET_KEY", env) == "placeholder-secret"
    assert load_secret("STT_HUB_GARAGE_SESSION_TOKEN", env, required=False) is None
    # The required form is unchanged: an omitted *required* variable still fails.
    with pytest.raises(ConfigError):
        load_secret("STT_HUB_GARAGE_SESSION_TOKEN", env)


def test_an_optional_secret_may_be_absent_or_explicitly_empty(tmp_path: Path) -> None:
    """Omitted and `KEY=` mean the same thing *for an optional* variable.

    Both are the statement "no temporary session". The empty form is accepted
    only here - for a variable whose documented meaning is that absence is
    normal - which is why an empty assignment for a required variable below
    still refuses.
    """
    from stt_hub.secrets import load_secret

    omitted = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
    )
    empty = tmp_path / "empty.secret"
    empty.write_text(
        "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
        "STT_HUB_GARAGE_SECRET_KEY=placeholder-secret\n"
        "STT_HUB_GARAGE_SESSION_TOKEN=\n",
        encoding="utf-8",
    )
    for path in (omitted, empty):
        assert (
            load_secret(
                "STT_HUB_GARAGE_SESSION_TOKEN",
                {"STT_HUB_GARAGE_SESSION_TOKEN_FILE": str(path)},
                required=False,
            )
            is None
        )


def test_a_required_secret_omitted_from_a_document_still_refuses(
    tmp_path: Path,
) -> None:
    """Half a credential is a broken deployment, not a configuration."""
    from stt_hub.secrets import load_secret

    document = _garage_document(
        tmp_path, STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>"
    )
    with pytest.raises(ConfigError) as excinfo:
        load_secret(
            "STT_HUB_GARAGE_SECRET_KEY",
            {"STT_HUB_GARAGE_SECRET_KEY_FILE": str(document)},
        )
    assert "STT_HUB_GARAGE_SECRET_KEY" in str(excinfo.value)


def test_an_empty_required_secret_in_a_document_still_refuses(tmp_path: Path) -> None:
    """`KEY=` for a *required* variable stays a start-up refusal."""
    from stt_hub.secrets import load_secret

    document = tmp_path / "partial.secret"
    document.write_text(
        "STT_HUB_GARAGE_ACCESS_KEY=<garage-fixture-key-b>\n"
        "STT_HUB_GARAGE_SECRET_KEY=\n",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError) as excinfo:
        load_secret(
            "STT_HUB_GARAGE_SECRET_KEY",
            {"STT_HUB_GARAGE_SECRET_KEY_FILE": str(document)},
        )
    assert "STT_HUB_GARAGE_SECRET_KEY" in str(excinfo.value)


def test_an_empty_secret_file_is_still_refused_for_an_optional_secret(
    tmp_path: Path,
) -> None:
    """A zero-byte file is a broken deployment even for an optional value.

    The optional rule is about a *document that does not name the key*, not
    about accepting a file that carries nothing at all.
    """
    from stt_hub.secrets import load_secret

    empty_file = tmp_path / "empty-file.secret"
    empty_file.write_text("", encoding="utf-8")
    with pytest.raises(ConfigError):
        load_secret(
            "STT_HUB_GARAGE_SESSION_TOKEN",
            {"STT_HUB_GARAGE_SESSION_TOKEN_FILE": str(empty_file)},
            required=False,
        )


def test_the_empty_value_rule_in_env_files_is_unchanged(tmp_path: Path) -> None:
    """`STT_HUB_ENV_FILE` still refuses an empty assignment for any key.

    The optional-secret rule above applies to a *secret document*, and it does
    not soften the environment-file grammar: omitting the line is how an
    environment file expresses "use the default".
    """
    from stt_hub.secrets import read_env_file

    for key in ("STT_HUB_GARAGE_SESSION_TOKEN", "STT_HUB_DB"):
        path = tmp_path / f"{key}.env"
        path.write_text(f"{key}=\n", encoding="utf-8")
        with pytest.raises(ConfigError) as excinfo:
            read_env_file(path)
        assert key in str(excinfo.value)


def test_settings_resolve_the_three_garage_shapes(tmp_path: Path) -> None:
    """The three documented shapes build the settings they promise.

    (a) Garage disabled; (b) access + secret without a session token;
    (c) access + secret + session token. All three must build, which is the
    acceptance criterion M1-R2-002 states.
    """
    base = {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": "placeholder-client",
        "STT_HUB_DB": str(tmp_path / "jobs.db"),
        "STT_HUB_STORAGE": str(tmp_path / "storage"),
        "STT_HUB_NYRALEI_BASE_URL": "http://127.0.0.1:9",
    }

    # (a) disabled
    disabled = Settings.from_env(dict(base))
    assert disabled.garage_configured is False
    assert disabled.garage_session_token is None

    two_key = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
    )
    # (b) long-lived key
    long_lived = Settings.from_env(
        {
            **base,
            "STT_HUB_GARAGE_ENDPOINT": "http://garage.example.invalid:3900",
            "STT_HUB_GARAGE_BUCKET": "placeholder-bucket",
            "STT_HUB_GARAGE_ACCESS_KEY_FILE": str(two_key),
            "STT_HUB_GARAGE_SECRET_KEY_FILE": str(two_key),
            "STT_HUB_GARAGE_SESSION_TOKEN_FILE": str(two_key),
        }
    )
    assert long_lived.garage_configured is True
    assert long_lived.garage_access_key == "<garage-fixture-key-b>"
    assert long_lived.garage_session_token is None

    # (c) temporary credentials
    three_key = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
        STT_HUB_GARAGE_SESSION_TOKEN="placeholder-session",
    )
    temporary = Settings.from_env(
        {
            **base,
            "STT_HUB_GARAGE_ENDPOINT": "http://garage.example.invalid:3900",
            "STT_HUB_GARAGE_BUCKET": "placeholder-bucket",
            "STT_HUB_GARAGE_ACCESS_KEY_FILE": str(three_key),
            "STT_HUB_GARAGE_SECRET_KEY_FILE": str(three_key),
            "STT_HUB_GARAGE_SESSION_TOKEN_FILE": str(three_key),
        }
    )
    assert temporary.garage_session_token == "placeholder-session"


def test_a_missing_client_token_still_fails_closed_in_every_shape(
    tmp_path: Path,
) -> None:
    """The required client token must never be weakened by the optional rule.

    The optional semantics apply to the Garage session token only. A missing
    client token is a refusal in the Garage-disabled shape and in both
    Garage-enabled shapes.
    """
    document = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
    )
    garage_pieces = {
        "STT_HUB_GARAGE_ENDPOINT": "http://garage.example.invalid:3900",
        "STT_HUB_GARAGE_BUCKET": "placeholder-bucket",
        "STT_HUB_GARAGE_ACCESS_KEY_FILE": str(document),
        "STT_HUB_GARAGE_SECRET_KEY_FILE": str(document),
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE": str(document),
    }
    for extra in ({}, garage_pieces):
        env = {
            "STT_HUB_SINGLE_PROCESS": "true",
            "STT_HUB_DB": str(tmp_path / "jobs.db"),
            "STT_HUB_STORAGE": str(tmp_path / "storage"),
            "STT_HUB_NYRALEI_BASE_URL": "http://127.0.0.1:9",
            **extra,
        }
        with pytest.raises(ConfigError) as excinfo:
            Settings.from_env(env)
        assert "STT_HUB_CLIENT_TOKEN" in str(excinfo.value)


def test_the_unit_puts_the_crash_loop_limiter_in_the_unit_section() -> None:
    """`StartLimitIntervalSec`/`StartLimitBurst` are `[Unit]` settings.

    systemd.unit(5) documents both as generic unit settings; a `[Service]`
    placement is ignored with a warning, so a crash-loop limit written there is
    a limit that does not exist.
    """
    text = UNIT_PATH.read_text(encoding="utf-8")
    sections: dict[str, list[str]] = {}
    current = None
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", ";")):
            continue
        if line.startswith("[") and line.endswith("]"):
            current = line
            sections.setdefault(current, [])
            continue
        if current is not None:
            sections[current].append(line)

    unit_body = "\n".join(sections.get("[Unit]", []))
    service_body = "\n".join(sections.get("[Service]", []))
    for directive in ("StartLimitIntervalSec", "StartLimitBurst"):
        assert f"{directive}=" in unit_body, (
            f"{directive} must be in [Unit]; systemd ignores it in [Service]"
        )
        assert f"{directive}=" not in service_body, (
            f"{directive} is in [Service], where systemd ignores it with a warning"
        )
    # The restart policy the limiter applies to belongs to [Service].
    assert "Restart=" in service_body
    assert "Restart=" not in unit_body


# --------------------------------------------------------------------------- #
# 7. M1-R3-003: the Garage credential contract at the Settings level
# --------------------------------------------------------------------------- #
#
# R2's evidence claimed that the Garage access key and secret key are required
# and that a document missing one of them refuses start-up. The settings loader
# did not enforce that: it called `_optional_secret` for all three Garage
# credentials, so `endpoint + bucket + access-key-only` produced a `Settings`
# with `garage_configured=False` instead of a refusal.
#
# The contract is now a property of the *deployment*: the endpoint/bucket switch
# is resolved first, and while it is off **no** Garage credential is read at
# all. Once it is on, the access key and the secret key are required and fail
# closed, and only the session token is optional. The assertions below are made
# through `Settings.from_env`, which is the call path an entrypoint really uses -
# not through `load_secret` in isolation.


def _garage_settings_env(tmp_path: Path, **overrides: str) -> dict[str, str]:
    """A minimal valid deployment environment, plus the caller's overrides."""
    env = {
        "STT_HUB_SINGLE_PROCESS": "true",
        "STT_HUB_CLIENT_TOKEN": "placeholder-client",
        "STT_HUB_DB": str(tmp_path / "jobs.db"),
        "STT_HUB_STORAGE": str(tmp_path / "storage"),
        "STT_HUB_NYRALEI_BASE_URL": "http://127.0.0.1:9",
    }
    env.update(overrides)
    return env


_SELECTED_GARAGE = {
    "STT_HUB_GARAGE_ENDPOINT": "http://garage.example.invalid:3900",
    "STT_HUB_GARAGE_BUCKET": "placeholder-bucket",
}


def test_a_disabled_garage_deployment_reads_no_garage_secret(tmp_path: Path) -> None:
    """Shape (a): nothing about Garage is read, not even a file that is there.

    Each Garage credential `_FILE` points at a path that does **not** exist. If
    the loader read them the deployment would fail, so this asserts the stronger
    property: while the capability is disabled the credential material is not
    touched at all.
    """
    missing = tmp_path / "not-a-real-garage-document"
    env = _garage_settings_env(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY_FILE=str(missing),
        STT_HUB_GARAGE_SECRET_KEY_FILE=str(missing),
        STT_HUB_GARAGE_SESSION_TOKEN_FILE=str(missing),
    )
    settings = Settings.from_env(env)
    assert settings.garage_configured is False
    assert settings.garage_access_key is None
    assert settings.garage_secret_key is None
    assert settings.garage_session_token is None


def test_a_half_selected_garage_stays_a_disabled_capability(tmp_path: Path) -> None:
    """Endpoint without bucket (or the reverse) is "not selected", not "broken".

    The switch is the pair; `garage_configured` has always documented that a
    partial switch is "not configured". What it must not do is read credential
    material for a capability the deployment has not selected.
    """
    missing = tmp_path / "not-a-real-garage-document"
    for partial in (
        {"STT_HUB_GARAGE_ENDPOINT": "http://garage.example.invalid:3900"},
        {"STT_HUB_GARAGE_BUCKET": "placeholder-bucket"},
    ):
        settings = Settings.from_env(
            _garage_settings_env(
                tmp_path,
                STT_HUB_GARAGE_ACCESS_KEY_FILE=str(missing),
                STT_HUB_GARAGE_SECRET_KEY_FILE=str(missing),
                **partial,
            )
        )
        assert settings.garage_configured is False


def test_a_selected_garage_requires_the_access_key(tmp_path: Path) -> None:
    """Endpoint + bucket + a document naming only the secret key refuses."""
    document = _garage_document(
        tmp_path, STT_HUB_GARAGE_SECRET_KEY="placeholder-secret"
    )
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(
            _garage_settings_env(
                tmp_path,
                STT_HUB_GARAGE_ACCESS_KEY_FILE=str(document),
                STT_HUB_GARAGE_SECRET_KEY_FILE=str(document),
                **_SELECTED_GARAGE,
            )
        )
    message = str(excinfo.value)
    assert "STT_HUB_GARAGE_ACCESS_KEY" in message
    # The refusal names only the variable that is missing: no value, and no
    # mention of the credential that *was* supplied.
    assert "placeholder-secret" not in message
    assert "STT_HUB_GARAGE_SECRET_KEY" not in message


def test_a_selected_garage_requires_the_secret_key(tmp_path: Path) -> None:
    """Endpoint + bucket + a document naming only the access key refuses."""
    document = _garage_document(
        tmp_path, STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>"
    )
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(
            _garage_settings_env(
                tmp_path,
                STT_HUB_GARAGE_ACCESS_KEY_FILE=str(document),
                STT_HUB_GARAGE_SECRET_KEY_FILE=str(document),
                **_SELECTED_GARAGE,
            )
        )
    message = str(excinfo.value)
    assert "STT_HUB_GARAGE_SECRET_KEY" in message
    assert "<garage-fixture-key-b>" not in message
    assert "STT_HUB_GARAGE_ACCESS_KEY" not in message


def test_a_selected_garage_requires_both_keys_when_nothing_is_supplied(
    tmp_path: Path,
) -> None:
    """A Garage with no credential source at all is a refusal, not a facade."""
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(_garage_settings_env(tmp_path, **_SELECTED_GARAGE))
    assert "STT_HUB_GARAGE_ACCESS_KEY" in str(excinfo.value)


def test_a_selected_garage_accepts_both_keys_without_a_session_token(
    tmp_path: Path,
) -> None:
    """The ordinary long-lived-key deployment: two keys, no session token."""
    document = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
    )
    settings = Settings.from_env(
        _garage_settings_env(
            tmp_path,
            STT_HUB_GARAGE_ACCESS_KEY_FILE=str(document),
            STT_HUB_GARAGE_SECRET_KEY_FILE=str(document),
            STT_HUB_GARAGE_SESSION_TOKEN_FILE=str(document),
            **_SELECTED_GARAGE,
        )
    )
    assert settings.garage_configured is True
    assert settings.garage_access_key == "<garage-fixture-key-b>"
    assert settings.garage_secret_key == "placeholder-secret"
    assert settings.garage_session_token is None


def test_a_session_token_remains_optional_and_is_used_when_present(
    tmp_path: Path,
) -> None:
    """Temporary credentials keep working: only the session token may be absent."""
    document = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
        STT_HUB_GARAGE_SESSION_TOKEN="placeholder-session",
    )
    settings = Settings.from_env(
        _garage_settings_env(
            tmp_path,
            STT_HUB_GARAGE_ACCESS_KEY_FILE=str(document),
            STT_HUB_GARAGE_SECRET_KEY_FILE=str(document),
            STT_HUB_GARAGE_SESSION_TOKEN_FILE=str(document),
            **_SELECTED_GARAGE,
        )
    )
    assert settings.garage_configured is True
    assert settings.garage_session_token == "placeholder-session"


@pytest.mark.parametrize(
    "variable",
    [
        "STT_HUB_ALLOWED_SOURCE_HOSTS",
        "STT_HUB_CLIENT_ID",
        "STT_HUB_DEFAULT_MODEL",
        "STT_HUB_NYRALEI_TOKEN",
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
    ],
)
def test_an_empty_present_value_is_refused_not_treated_as_unset(
    tmp_path: Path, variable: str
) -> None:
    """M1-R4-001: "optional" means *absent*, not *blank*.

    R3 made every generic blank value mean "unset" so a rendered ``KEY: ""``
    would start the facade. That was the wrong end of the fix: it silently
    collapsed an explicit-but-empty client identity to ``default``, turned an
    explicit-but-empty allowlist into "no URL source", and let a blank
    ``<VAR>_FILE`` fall through to an older credential. The rendered artifact now
    expresses "unset" as YAML ``null`` (or omits the key), and every one of these
    blank entries is a start-up refusal that names its variable.

    ``STT_HUB_NYRALEI_TOKEN`` is included on purpose: it is an *optional* secret,
    and it is still refused when it is present and blank. Only an **absent** key
    - or a multi-key *document* that omits the one documented-optional member -
    means "unset" for it.
    """
    document = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
    )
    overrides: dict[str, str] = {
        "STT_HUB_GARAGE_ACCESS_KEY_FILE": str(document),
        "STT_HUB_GARAGE_SECRET_KEY_FILE": str(document),
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE": str(document),
        variable: "",
        **_SELECTED_GARAGE,
    }
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(_garage_settings_env(tmp_path, **overrides))
    message = str(excinfo.value)
    assert variable in message
    # The refusal names the variable and carries no value.
    assert "<garage-fixture-key-b>" not in message
    assert "placeholder-secret" not in message


def test_an_absent_optional_value_is_still_unset_not_a_refusal(
    tmp_path: Path,
) -> None:
    """The complement of the test above: *absence* is what means "unset".

    A selected Garage with a two-key document omits the session token, and an
    optional string that is simply not set falls back to its documented default.
    Neither is a blank explicit value, so neither may refuse.
    """
    document = _garage_document(
        tmp_path,
        STT_HUB_GARAGE_ACCESS_KEY="<garage-fixture-key-b>",
        STT_HUB_GARAGE_SECRET_KEY="placeholder-secret",
    )
    settings = Settings.from_env(
        _garage_settings_env(
            tmp_path,
            STT_HUB_GARAGE_ACCESS_KEY_FILE=str(document),
            STT_HUB_GARAGE_SECRET_KEY_FILE=str(document),
            STT_HUB_GARAGE_SESSION_TOKEN_FILE=str(document),
            **_SELECTED_GARAGE,
        )
    )
    assert settings.garage_session_token is None
    assert settings.allowed_source_hosts == ()
    assert settings.default_model == DEFAULT_MODEL_NAME
    assert settings.client_id == "default"
    assert settings.nyralei_token is None
    assert settings.garage_configured is True
    assert settings.garage_access_key == "<garage-fixture-key-b>"


def test_an_empty_required_secret_still_fails_closed(tmp_path: Path) -> None:
    """The client token keeps refusing an empty value in every shape.

    The render rule above is about *optional* variables. A blank client token is
    a facade that cannot authenticate anybody, so it stays a start-up refusal -
    in the disabled shape and in a selected Garage alike - and so does a blank
    credential *file* path.
    """
    for extra in ({}, _SELECTED_GARAGE):
        env = _garage_settings_env(tmp_path, **extra)
        env["STT_HUB_CLIENT_TOKEN"] = ""
        with pytest.raises(ConfigError) as excinfo:
            Settings.from_env(env)
        assert "STT_HUB_CLIENT_TOKEN" in str(excinfo.value)
    env = _garage_settings_env(tmp_path)
    del env["STT_HUB_CLIENT_TOKEN"]
    env["STT_HUB_CLIENT_TOKEN_FILE"] = ""
    with pytest.raises(ConfigError) as excinfo:
        Settings.from_env(env)
    assert "STT_HUB_CLIENT_TOKEN" in str(excinfo.value)


def test_the_environment_file_still_refuses_an_empty_assignment(
    tmp_path: Path,
) -> None:
    """`/etc/stt-hub/stt-hub.env` did not get softer.

    The empty-string *render* rule is about a container's environment. The
    strict `KEY=VALUE` grammar the installed systemd template is parsed with is
    a different mechanism and keeps refusing `KEY=` for every key.
    """
    from stt_hub.secrets import read_env_file

    for key in ("STT_HUB_ALLOWED_SOURCE_HOSTS", "STT_HUB_CLIENT_ID", "STT_HUB_DB"):
        path = tmp_path / f"{key}.env"
        path.write_text(f"{key}=\n", encoding="utf-8")
        with pytest.raises(ConfigError) as excinfo:
            read_env_file(path)
        assert key in str(excinfo.value)


# --------------------------------------------------------------------------- #
# 8. The systemd Garage workflow has one owner: the operator's own fragment
# --------------------------------------------------------------------------- #
#
# M1-R4-002 removed `deploy/systemd/stt-hub-garage.conf`. The tracked systemd
# surface is now exactly one unit, and the only owner of the Garage endpoint,
# bucket and credential material on a systemd host is the operator's own
# non-tracked `/etc/systemd/system/stt-hub.service.d/*.conf` fragment (or an
# operator-owned `EnvironmentFile`), documented in runbook section 2.2. Two
# properties are pinned below: no tracked Garage unit/drop-in exists, and the
# tracked environment template still installs Garage-disabled.


def test_no_tracked_systemd_artifact_enables_garage() -> None:
    """The tracked systemd directory holds one unit and no Garage fragment.

    A second tracked artifact is what made the R3 workflow ambiguous: it told the
    operator both to edit the fragment and to add the same declarations to the
    main unit. The unit is the whole tracked surface; Garage is expressed in the
    operator's own non-tracked file (runbook section 2.2), so a credential is
    never declared in two places and never appears in a tracked file.
    """
    tracked = sorted(path.name for path in SYSTEMD_DIR.iterdir() if path.is_file())
    assert tracked == [UNIT_PATH.name], (
        "the only tracked systemd artifact must be the facade unit; found "
        f"{tracked}"
    )
    assert not (SYSTEMD_DIR / "stt-hub-garage.conf").exists(), (
        "the Garage drop-in was removed in M1-R4-002; Garage belongs to the "
        "operator's own service fragment, not to a tracked artifact"
    )
    # Nothing tracked may ship a live Garage switch or credential assignment.
    for path in SYSTEMD_DIR.iterdir():
        if not path.is_file():
            continue
        for line in _directive_lines(path.read_text(encoding="utf-8")):
            assert "STT_HUB_GARAGE" not in line, (
                f"{path.name} configures Garage ({line!r}); the tracked unit "
                "must stay Garage-disabled"
            )


def test_the_runbook_documents_one_owner_for_the_systemd_garage_workflow() -> None:
    """Runbook 2.2 must name exactly one place the operator declares Garage.

    The removed drop-in is described in the rejection record as "neither an
    installed enabled configuration nor a single clear template workflow". The
    replacement has to be a single procedure: the operator's own fragment under
    ``/etc/systemd/system/stt-hub.service.d/``, pointing ``_FILE`` variables at
    one 0600 document. The tracked unit is never edited for Garage.
    """
    if not RUNBOOK_PATH.is_file():
        pytest.skip("internal archived runbook is not published in the public repository")
    text = RUNBOOK_PATH.read_text(encoding="utf-8")
    assert "stt-hub-garage.conf" not in text, (
        "the runbook still installs the removed Garage drop-in"
    )
    assert "/etc/systemd/system/stt-hub.service.d/" in text, (
        "runbook 2.2 must name the operator-owned fragment directory"
    )
    for fragment in (
        "Environment=STT_HUB_GARAGE_ENDPOINT=",
        "Environment=STT_HUB_GARAGE_BUCKET=",
        "Environment=STT_HUB_GARAGE_ACCESS_KEY_FILE=",
        "Environment=STT_HUB_GARAGE_SECRET_KEY_FILE=",
        "Environment=STT_HUB_GARAGE_SESSION_TOKEN_FILE=",
    ):
        assert fragment in text, (
            f"runbook 2.2 must show the fragment declaration {fragment!r}"
        )
    # The procedure must not require editing the tracked unit as well.
    assert "add them to the main unit" not in text, (
        "the runbook must not tell the operator to mirror a Garage credential "
        "declaration into the tracked unit"
    )


def test_the_tracked_env_template_leaves_garage_disabled() -> None:
    """Shape (a) is the template's default state.

    An endpoint plus a bucket selects Garage, and a selected Garage requires the
    access key and the secret key. The tracked template carries no credential
    source, so it must not select the capability either - otherwise the
    documented systemd deployment cannot start.
    """
    assert "STT_HUB_GARAGE_ENDPOINT" in ENV_EXAMPLE_PATH.read_text(encoding="utf-8")
    from stt_hub.secrets import read_env_file

    values = read_env_file(ENV_EXAMPLE_PATH)
    # Either the switch is absent, or it is not a complete (endpoint, bucket)
    # pair. Both mean "the capability is not selected".
    selected = bool(
        values.get("STT_HUB_GARAGE_ENDPOINT") and values.get("STT_HUB_GARAGE_BUCKET")
    )
    assert not selected, (
        "deploy/env.example selects Garage while supplying no credential "
        "source; the settings loader would then require the access key and the "
        "secret key and the documented deployment would refuse start-up"
    )
    # Neither may any live `_FILE` Garage path be assigned by the template: the
    # credential paths are the operator fragment's business (runbook 2.2).
    for key in values:
        assert not key.startswith("STT_HUB_GARAGE_") or key in (
            "STT_HUB_GARAGE_MODE",
            "STT_HUB_GARAGE_REGION",
            "STT_HUB_GARAGE_PRESIGN_TTL_SECONDS",
            "STT_HUB_GARAGE_PATH_STYLE",
        ), f"the tracked template assigns the Garage variable {key}"
    # And the template really does start through the production loader.
    env = dict(values)
    env["STT_HUB_DB"] = "/placeholder/jobs.db"
    env["STT_HUB_STORAGE"] = "/placeholder/storage"
    env["STT_HUB_CLIENT_TOKEN"] = "placeholder-client"
    settings = Settings.from_env(env)
    assert settings.garage_configured is False
    assert settings.garage_access_key is None
    assert settings.garage_secret_key is None
