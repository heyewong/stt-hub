"""The single secret-loading contract (PRD section 9, A15).

M1 needs exactly **one** answer to "where did this value come from", and it has
to be the same answer in the systemd unit, the compose file, ``.env.example``,
the runbook and the tests. This module is that answer.

There are three sources, and they are ranked. The rank is explicit and tested:

1. an explicit ``<VAR>`` process environment variable;
2. ``<VAR>_FILE``, a path to a file holding the value;
3. the file ``<CREDENTIALS_DIRECTORY>/<credential name>``, which is where
   systemd's ``LoadCredential=`` puts it;
4. otherwise the variable's built-in default (or "unset" when it has none).

The order matters because the deployment mechanisms overlap: systemd passes an
``EnvironmentFile`` *and* a credential, and a test passes an explicit mapping
*and* a file. "Explicit beats implicit" is the only rule that makes a deliberate
operator override possible without also making an accidental stale file win.

Two properties are load-bearing and are why this is not just ``os.environ.get``:

* **The value never enters the process environment.** ``STT_HUB_ENV_FILE`` is
  parsed into a mapping and handed to :meth:`Settings.from_env` directly. A
  secret that is only ever passed as an argument cannot be seen in
  ``/proc/<pid>/environ``, ``ps e``, ``docker inspect``, or the environment of a
  child process. Nothing here writes back to ``os.environ``.
* **The parse is strict and total.** No ``source``, no shell, no ``eval``, no
  variable expansion, no command substitution: a file is a list of
  ``KEY=VALUE`` lines and anything else is a start-up refusal. A secret file is
  read by a root-owned service; treating it as shell input would turn a
  credential file into a code-execution vector, and silently ignoring a typo
  would turn it into a configuration that does not do what it says.

Every refusal names the *variable* or the *line number* and never a value, so a
start-up error can be pasted into a ticket (A15).

Required versus optional is part of the same contract, and it is implemented
here rather than by each caller:

* a **required** secret (the client token, the upstream token, the Garage access
  key) must resolve to a non-empty value from *some* source; a file or document
  that omits it is a refusal, and so is ``KEY=``;
* an **optional** secret (the Garage session token, whose absence is the normal
  long-lived-credential deployment) resolves to ``None`` when nothing supplies
  it, and "nothing supplies it" includes a multi-key document that simply does
  not name it. ``Variable=`` inside such a *document* is treated the same way
  for those variables only - "omitted" and "present but empty" mean the same
  thing for a value whose documented meaning is "no temporary session", so
  refusing one and accepting the other would be an arbitrary distinction an
  operator cannot see. That is a property of the *document* branch and of no
  other source.
* a source that is **present but blank** anywhere else is a refusal rather than
  an absence: an empty ``<VAR>``, an empty ``<VAR>_FILE`` and an empty entry in
  the process environment all say "this deployment names the variable and
  supplied nothing". A blank ``_FILE`` in particular must never be read as "no
  file named", because that would let a lower-precedence credential directory
  supply a *stale* value during an operator change (M1-R4-001). Deployment
  mechanisms express "unset" by omission, or by a YAML ``null`` entry - never by
  an empty string.

:func:`load_secret` therefore takes ``required``, and
:meth:`stt_hub.config.Settings.from_env` passes it through instead of catching a
refusal and re-interpreting it. Nothing else decides what "optional" means, and
Compose, the systemd template and the runbook are written to the same rule.
"""

from __future__ import annotations

import os
import re
import stat
from pathlib import Path
from typing import Any, Mapping

from stt_hub.config import ConfigError

__all__ = [
    "ENV_FILE_VAR",
    "CREDENTIALS_DIR_VAR",
    "FILE_SUFFIX",
    "MAX_ENV_FILE_BYTES",
    "SECRET_VARIABLES",
    "CREDENTIAL_NAMES",
    "read_env_file",
    "load_secret",
    "load_environ",
    "secret_sources",
]

#: Points at a file of ``KEY=VALUE`` lines, parsed by :func:`read_env_file`.
#: Set by the compose deployment (the mounted docker secret) and available to
#: systemd as an alternative to ``EnvironmentFile``.
ENV_FILE_VAR = "STT_HUB_ENV_FILE"

#: Set *by systemd itself* when the unit uses ``LoadCredential=``. It names a
#: per-unit, per-boot tmpfs directory readable only by the service user, which is
#: why a credential is preferred over an environment value for a secret.
CREDENTIALS_DIR_VAR = "CREDENTIALS_DIRECTORY"

#: Suffix that turns ``STT_HUB_CLIENT_TOKEN`` into ``STT_HUB_CLIENT_TOKEN_FILE``.
FILE_SUFFIX = "_FILE"

#: Upper bound on the size of a configuration file, in bytes. The file is read
#: at start-up, so an accidentally-pointed-at multi-gigabyte file (a disk image,
#: a log) must be refused instead of read into memory. 64 KiB is far more than
#: any plausible environment file and small enough to be harmless.
MAX_ENV_FILE_BYTES = 64 * 1024

#: The variables this contract treats as secrets. Each may be supplied through
#: any of the three sources; the ordering is identical for all of them, so a
#: deployment never has to remember which mechanism belongs to which secret.
SECRET_VARIABLES: tuple[str, ...] = (
    "STT_HUB_CLIENT_TOKEN",
    "STT_HUB_NYRALEI_TOKEN",
    "STT_HUB_GARAGE_ACCESS_KEY",
    "STT_HUB_GARAGE_SECRET_KEY",
    "STT_HUB_GARAGE_SESSION_TOKEN",
    "STT_HUB_WORKER_TOKEN",
    "STT_HUB_SOURCE_GRANT_SECRET",
    # J6: the Hugging Face token pyannote needs to build the diarization
    # pipeline. It is a credential like any other; the Worker adapter reads it
    # through this contract and never logs it.
    "STT_HUB_WHISPERX_HF_TOKEN",
    # J7: the operator credential of the read-only panel. A third principal,
    # separate from the client token (public owner scope) and the Worker token
    # (``/internal/v1``); it authorizes reads only.
    "STT_HUB_OPERATOR_TOKEN",
)

#: Credential names ``LoadCredential=`` may use, and the variable each fills.
#:
#: The names are the *files* systemd copies into ``$CREDENTIALS_DIRECTORY``; they
#: are deliberately snake_case and identical to what
#: ``deploy/systemd/stt-hub.service`` declares, because a mismatch here is a
#: deployment that starts with a missing secret and no explanation. This mapping
#: is the single authority :func:`load_secret` consults, and the deployment
#: tests assert the unit/compose agree with it.
CREDENTIAL_NAMES: dict[str, str] = {
    "stt_hub_client_token": "STT_HUB_CLIENT_TOKEN",
    "stt_hub_nyralei_token": "STT_HUB_NYRALEI_TOKEN",
    "stt_hub_garage_access_key": "STT_HUB_GARAGE_ACCESS_KEY",
    "stt_hub_garage_secret_key": "STT_HUB_GARAGE_SECRET_KEY",
    "stt_hub_garage_session_token": "STT_HUB_GARAGE_SESSION_TOKEN",
}

#: Keys accepted in ``STT_HUB_ENV_FILE``. The file is *not* an arbitrary key/value
#: store: an unknown key is refused rather than ignored, because a typo in a
#: secret file is otherwise a silently-defaulted setting. The set is exactly the
#: variables ``Settings.from_env`` reads plus the ``_FILE`` indirections.
_ALLOWED_ENV_KEYS: frozenset[str] = frozenset(
    {
        "STT_HUB_CLIENT_TOKEN",
        "STT_HUB_CLIENT_ID",
        "STT_HUB_DB",
        "STT_HUB_STORAGE",
        "STT_HUB_NYRALEI_BASE_URL",
        "STT_HUB_NYRALEI_TOKEN",
        "STT_HUB_NYRALEI_VERSION",
        "STT_HUB_NYRALEI_TIMEOUT_SECONDS",
        "STT_HUB_MAX_UPLOAD_BYTES",
        "STT_HUB_MAX_URL_BYTES",
        "STT_HUB_DISPATCH_INTERVAL_SECONDS",
        "STT_HUB_DISPATCH_MAX_ATTEMPTS",
        "STT_HUB_RECONCILE_INTERVAL_SECONDS",
        "STT_HUB_OUTBOX_PROCESSING_STALE_SECONDS",
        "STT_HUB_UNCERTAINTY_TTL_SECONDS",
        "STT_HUB_INPUT_RETENTION_DAYS",
        "STT_HUB_RESULT_RETENTION_DAYS",
        "STT_HUB_CLEANUP_INTERVAL_SECONDS",
        "STT_HUB_STORAGE_HIGH_WATER_BYTES",
        "STT_HUB_STORAGE_HIGH_WATER_FLOOR_BYTES",
        "STT_HUB_ALLOWED_SOURCE_HOSTS",
        "STT_HUB_SOURCE_CONNECT_TIMEOUT_SECONDS",
        "STT_HUB_SOURCE_TIMEOUT_SECONDS",
        "STT_HUB_GARAGE_ENDPOINT",
        "STT_HUB_GARAGE_BUCKET",
        "STT_HUB_GARAGE_MODE",
        "STT_HUB_GARAGE_REGION",
        "STT_HUB_GARAGE_PRESIGN_TTL_SECONDS",
        "STT_HUB_GARAGE_PATH_STYLE",
        "STT_HUB_GARAGE_ACCESS_KEY",
        "STT_HUB_GARAGE_SECRET_KEY",
        "STT_HUB_GARAGE_SESSION_TOKEN",
        "STT_HUB_DEFAULT_MODEL",
        "STT_HUB_SINGLE_PROCESS",
        "STT_OPENAI_SYNC_ENABLED",
        "STT_OPENAI_SYNC_MODE",
        "STT_HUB_SPEECH_SYNC_WAIT_SECONDS",
        "STT_OPENAI_SYNC_TIMEOUT_SECONDS",
        # J3/J5 JetStream task transport. Declared here so the env-file grammar
        # accepts them; J5 made the publisher the production consumer (default
        # on), with the switch-off shape being an explicit read-only posture.
        "STT_HUB_NATS_URL",
        "STT_HUB_NATS_STREAM",
        "STT_HUB_NATS_CONSUMER",
        "STT_HUB_NATS_SUBJECT",
        "STT_HUB_NATS_MAX_BYTES",
        "STT_HUB_NATS_MAX_MSGS",
        "STT_HUB_NATS_MAX_AGE_SECONDS",
        "STT_HUB_NATS_DUPLICATE_WINDOW_SECONDS",
        "STT_HUB_NATS_MAX_DELIVER",
        "STT_HUB_NATS_ACK_WAIT_SECONDS",
        "STT_HUB_NATS_NAK_DELAY_SECONDS",
        "STT_HUB_NATS_PUBLISH_TIMEOUT_SECONDS",
        "STT_HUB_NATS_CONNECT_TIMEOUT_SECONDS",
        "STT_HUB_COMMAND_MAX_BYTES",
        "STT_HUB_OUTBOX_MAX_PENDING",
        "STT_HUB_JS_PUBLISHER_ENABLED",
        # J4 internal Worker HTTP v1: the Server's Worker identity/secret and the
        # payload/observation bounds, plus the Worker process's own variables
        # (its env file is parsed by this same grammar, so its keys belong here).
        # Declaring them activates nothing.
        "STT_HUB_WORKER_ID",
        "STT_HUB_WORKER_TOKEN",
        "STT_HUB_INTERNAL_JSON_MAX_BYTES",
        "STT_HUB_MAX_INLINE_RESULT_BYTES",
        "STT_HUB_MAX_RESULT_ARTIFACT_BYTES",
        "STT_HUB_WORKER_STALE_SECONDS",
        "STT_HUB_SOURCE_GRANT_TTL_SECONDS",
        "STT_HUB_SOURCE_GRANT_SECRET",
        "STT_HUB_PUBLISH_INTERVAL_SECONDS",
        "STT_HUB_SERVER_URL",
        "STT_HUB_STALL_TIMEOUT_SECONDS",
        "STT_HUB_WORKER_STATUS_INTERVAL_SECONDS",
        "STT_HUB_WORKER_ACK_WAIT_SECONDS",
        "STT_HUB_WORKER_HTTP_TIMEOUT_SECONDS",
        "STT_HUB_WORKER_IDLE_EXIT_SECONDS",
        "STT_HUB_WORKER_GATE_INTERVAL_SECONDS",
        "STT_HUB_WORKER_GATE_LAUNCH_COOLDOWN_SECONDS",
        "STT_HUB_WORKER_LAUNCHER",
        "STT_HUB_WORKER_WAKE_COMMAND",
        "STT_HUB_WORKER_LOG",
        "STT_HUB_WORKER_HEARTBEAT",
        "STT_HUB_WORKER_HEARTBEAT_INTERVAL_SECONDS",
        "STT_HUB_WORKER_STARTUP_TIMEOUT_SECONDS",
        "STT_HUB_WORKER_BACKEND",
        "STT_HUB_WORKER_MODELS",
        "STT_HUB_WORKER_MAX_DELIVER",
        "STT_HUB_WORKER_INCARNATION",
        # J6 WhisperX backend (read by the GPU Worker process, not the Server).
        # Declaring them activates nothing; the pinned stack is installed only on
        # the GPU host. ``STT_HUB_WHISPERX_HF_TOKEN`` is a secret (see above).
        "STT_HUB_WHISPERX_ASR_MODEL",
        "STT_HUB_WHISPERX_SERVED_MODELS",
        "STT_HUB_WHISPERX_LANGUAGE",
        "STT_HUB_WHISPERX_DEVICE",
        "STT_HUB_WHISPERX_COMPUTE_TYPE",
        "STT_HUB_WHISPERX_BATCH_SIZE",
        "STT_HUB_WHISPERX_BEAM_SIZE",
        "STT_HUB_WHISPERX_VAD_METHOD",
        "STT_HUB_WHISPERX_ALIGNMENT_ENABLED",
        "STT_HUB_WHISPERX_ALIGNMENT_MODELS",
        "STT_HUB_WHISPERX_DIARIZATION_ENABLED",
        "STT_HUB_WHISPERX_DIARIZATION_MODEL",
        "STT_HUB_WHISPERX_MIN_SPEAKERS",
        "STT_HUB_WHISPERX_MAX_SPEAKERS",
        "STT_HUB_WHISPERX_CACHE_DIR",
        "STT_HUB_WHISPERX_TASK_CACHE_DIR",
        "STT_HUB_WHISPERX_LOCAL_FILES_ONLY",
        "STT_HUB_WHISPERX_HF_TOKEN",
        # J7 read-only operator panel: the credential variable and its
        # ``_FILE`` indirection, plus the two panel knobs that ride the same
        # env-file grammar.
        "STT_HUB_OPERATOR_TOKEN",
        "STT_HUB_OPERATOR_STALE_SECONDS",
        "STT_HUB_OPERATOR_BROKER_SAMPLE_SECONDS",
        "STT_HUB_OPERATOR_MAX_JOBS",
        # ``_FILE`` indirections for the secret variables.
        "STT_HUB_CLIENT_TOKEN_FILE",
        "STT_HUB_NYRALEI_TOKEN_FILE",
        "STT_HUB_GARAGE_ACCESS_KEY_FILE",
        "STT_HUB_GARAGE_SECRET_KEY_FILE",
        "STT_HUB_GARAGE_SESSION_TOKEN_FILE",
        "STT_HUB_WORKER_TOKEN_FILE",
        "STT_HUB_SOURCE_GRANT_SECRET_FILE",
        "STT_HUB_WHISPERX_HF_TOKEN_FILE",
        "STT_HUB_OPERATOR_TOKEN_FILE",
    }
)

#: A duplicate key is a refusal: two lines for one variable is ambiguous, and
#: guessing which wins would make the effective configuration depend on file
#: order in a way no operator can see. The same shape rule as a POSIX shell
#: variable name, minus the leading-digit case.
_VALID_KEY = re.compile(r"^[A-Z_][A-Z0-9_]*$")


def _reject(reason: str) -> ConfigError:
    """Build a refusal that names the rule and never a value."""
    return ConfigError(f"environment file is invalid: {reason}")


def _check_owner_permissions(path: Path) -> str | None:
    """Return a warning string when ``path`` is readable beyond its owner.

    The secret contract's second line of defence. ``mode 0600`` is what the
    runbook tells an operator to install, and a file that is group- or
    world-readable has already leaked its contents to anyone who can read the
    directory - it is worth saying so loudly at start-up.

    This is a **warning**, not a refusal, and the choice is deliberate: refusing
    outright would make the facade unstartable on a deployment whose
    administrator deliberately granted group read (for example a shared service
    account), turning a hygiene problem into an outage. The warning is emitted
    once per file at start-up so it is visible in ``journalctl``, and the
    deployment tests assert it is produced for a permissive file. The value is
    never included in the message.
    """
    try:
        info = path.stat()
    except OSError:  # pragma: no cover - raced removal
        return None
    if info.st_mode & (stat.S_IRGRP | stat.S_IROTH | stat.S_IWGRP | stat.S_IWOTH):
        return (
            f"secret file {path.name} is readable beyond its owner "
            f"(mode {stat.S_IMODE(info.st_mode):04o}); install it as 0600"
        )
    return None


def _read_text_file(path: Path, *, what: str) -> str:
    """Read a small UTF-8 file, refusing every failure mode explicitly.

    Refusals: a missing/unreadable file, a file larger than
    :data:`MAX_ENV_FILE_BYTES`, a file that is not UTF-8, and an empty file.
    Each names the *kind* of problem (never a value), which is what lets an
    operator fix a deployment from the log line alone.
    """
    try:
        info = path.stat()
    except FileNotFoundError as exc:
        raise ConfigError(f"{what} does not exist") from exc
    except OSError as exc:
        raise ConfigError(f"{what} could not be read ({type(exc).__name__})") from exc

    if not stat.S_ISREG(info.st_mode):
        raise ConfigError(f"{what} is not a regular file")
    if info.st_size > MAX_ENV_FILE_BYTES:
        raise ConfigError(
            f"{what} is larger than the {MAX_ENV_FILE_BYTES} byte limit"
        )
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise ConfigError(f"{what} could not be read ({type(exc).__name__})") from exc
    if len(raw) > MAX_ENV_FILE_BYTES:
        # The size can change between ``stat`` and the read; re-check.
        raise ConfigError(
            f"{what} is larger than the {MAX_ENV_FILE_BYTES} byte limit"
        )
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ConfigError(f"{what} is not valid UTF-8") from exc


def strip_line_ending(value: str) -> str:
    """Remove at most **one** trailing newline (``\\n`` or ``\\r\\n``).

    Editors and ``echo`` add exactly one newline, and that newline must not
    become part of a token - a bearer token with a trailing ``\\n`` is a token
    that fails authentication with no useful error. Everything else is preserved
    byte-for-byte, including internal whitespace and any *further* newline: a
    file whose value genuinely spans lines is not something this contract
    guesses about.
    """
    if value.endswith("\r\n"):
        return value[:-2]
    if value.endswith("\n"):
        return value[:-1]
    return value


def read_env_file(path: str | os.PathLike[str]) -> dict[str, str]:
    """Parse a ``KEY=VALUE`` file into a mapping (never into ``os.environ``).

    The grammar is deliberately tiny, because the file is a credential:

    * one ``KEY=VALUE`` per line, ``KEY`` matching ``[A-Z_][A-Z0-9_]*``;
    * blank lines and lines whose first non-space character is ``#`` are
      comments and are skipped;
    * a UTF-8 BOM on the first line is tolerated (some editors add one);
    * ``VALUE`` is taken **verbatim** after the first ``=``, minus one trailing
      line ending. There is no quote processing, no escaping, no ``$``
      expansion and no ``\\`` continuation: a value is exactly the bytes
      between the ``=`` and the end of the line, so a token containing ``$``,
      a space, a ``#`` or a quote needs no escaping rule to remember.

    Refusals (all :class:`ConfigError`, none echoing a value):

    * an unreadable, oversized, non-regular or non-UTF-8 file;
    * a line that is not a comment and not ``KEY=VALUE``;
    * a **duplicate** key (the effective configuration would depend on order);
    * an **unknown** key (a typo would otherwise become a silent default);
    * a **NUL** byte anywhere (it truncates in C consumers and is never
      legitimate in this format);
    * an empty value for a key that is present (``KEY=`` is almost always a
      mistake; a deployment that wants the default should omit the line).
    """
    text = _read_text_file(Path(path), what=f"environment file {Path(path).name}")
    if "\x00" in text:
        raise _reject("it contains a NUL byte")

    values: dict[str, str] = {}
    for number, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line
        if number == 1:
            line = line.lstrip("\ufeff")
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if "=" not in line:
            raise _reject(f"line {number} is not a KEY=VALUE assignment")
        key, _, value = line.partition("=")
        key = key.strip()
        if not _VALID_KEY.match(key):
            raise _reject(f"line {number} has an invalid key")
        if key not in _ALLOWED_ENV_KEYS:
            raise _reject(f"line {number} sets an unknown key ({key})")
        if key in values:
            raise _reject(f"key {key} is set more than once")
        value = strip_line_ending(value)
        if not value.strip():
            raise _reject(f"key {key} has an empty value")
        values[key] = value

    if not values:
        raise _reject("it contains no assignments")
    return values


def load_environ(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Build the effective environment mapping for :meth:`Settings.from_env`.

    Precedence, from highest to lowest:

    1. the explicit process environment (``environ``, or ``os.environ``);
    2. the file named by ``STT_HUB_ENV_FILE``;
    3. the built-in defaults ``Settings.from_env`` applies to whatever is absent.

    ``STT_HUB_ENV_FILE`` itself may be set in the process environment or passed
    in ``environ``; it is not read from the file it names (that would be a
    self-referential loop with no useful meaning).

    The returned mapping is a **copy**: nothing is written back to
    ``os.environ``, which is what keeps a secret out of ``/proc/<pid>/environ``
    and out of every child process the facade spawns.
    """
    source: Mapping[str, str] = os.environ if environ is None else environ
    merged: dict[str, str] = {}

    env_file = source.get(ENV_FILE_VAR)
    if env_file:
        merged.update(read_env_file(env_file))

    # The process environment wins over the file: an operator who exports a
    # value deliberately must not be silently overridden by a stale file.
    for key, value in source.items():
        if key == ENV_FILE_VAR:
            continue
        merged[key] = value
    return merged


def secret_sources(env: Mapping[str, str]) -> list[str]:
    """Human-readable warnings about secret file hygiene, for start-up logging.

    Returns one message per secret file that is readable beyond its owner. The
    messages contain a *file name* and a mode, never a value.
    """
    warnings: list[str] = []
    for variable in SECRET_VARIABLES:
        raw = env.get(variable + FILE_SUFFIX)
        if not raw:
            continue
        warning = _check_owner_permissions(Path(raw))
        if warning:
            warnings.append(warning)
    credentials_dir = env.get(CREDENTIALS_DIR_VAR)
    if credentials_dir:
        for credential in CREDENTIAL_NAMES:
            candidate = Path(credentials_dir) / credential
            if candidate.exists():
                warning = _check_owner_permissions(candidate)
                if warning:
                    warnings.append(warning)
    return warnings


def _value_from_file(
    text: str, variable: str, *, what: str, required: bool = True
) -> str | None:
    """Extract ``variable``'s value from a secret file's contents.

    A secret file has two legitimate shapes, and both are supported so an
    operator does not have to guess which one this contract wants:

    * **the bare value** - the whole file is the secret. This is what
      ``LoadCredential`` produces and what a single-token file looks like, and
      it is tried first because a token is allowed to contain ``=``.
    * **a ``KEY=VALUE`` document** - the file names its own keys, which is the
      only way one mounted file can carry several credentials (the Garage
      access key, secret key and session token). Parsed with the same strict
      grammar as :func:`read_env_file`... except that a key outside the known
      set is *tolerated* here, because a secret file may legitimately carry
      material for a future release and refusing it would make an otherwise
      correct deployment fail to start.

    The distinction is made by structure, not by guessing: the content is
    treated as a document only when its first non-comment line looks like an
    assignment for a known variable. A bare token therefore stays a bare token,
    even if it happens to contain an ``=`` sign.

    ``required`` decides what "the document does not name this variable" and
    "the document names it with an empty value" mean, and this is the one place
    the required/optional distinction is implemented:

    * ``required=True`` (the client token, the upstream token, the Garage
      **access key**): the variable is expected here, so a document that omits
      it - or writes ``KEY=`` - is a deployment that forgot half a credential.
      Both are refusals.
    * ``required=False`` (the optional **Garage session token**, whose literal
      meaning is "no temporary session"): a document that omits it means
      *unset*, and ``KEY=`` means *unset* as well. They are the same statement,
      and neither is a byte-error. A document that *does* name a non-empty
      value still returns that value, so temporary credentials keep working.

    Returning ``None`` for the optional case is what lets a single mounted
    multi-key document serve a credential set whose members are not all present,
    which the Compose deployment needs (access key + secret key, no session
    token). It is also the one place ``KEY=`` is accepted rather than refused,
    and only for a variable whose contract explicitly says "omitted means
    unset"; every other empty assignment stays a start-up refusal.
    """
    stripped = text.strip()
    if not stripped:
        raise ConfigError(f"{what} is empty")

    if "\x00" in text:
        raise ConfigError(f"{what} contains a NUL byte")

    lines = [
        line
        for line in text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    looks_like_document = bool(lines) and "=" in lines[0] and lines[0].split("=", 1)[
        0
    ].strip().startswith("STT_")

    if looks_like_document:
        found: dict[str, str] = {}
        for number, line in enumerate(lines, start=1):
            if "=" not in line:
                raise ConfigError(f"{what} line {number} is not a KEY=VALUE assignment")
            key, _, raw_value = line.partition("=")
            key = key.strip()
            if not _VALID_KEY.match(key):
                raise ConfigError(f"{what} line {number} has an invalid key")
            if key in found:
                raise ConfigError(f"{what} sets {key} more than once")
            found[key] = strip_line_ending(raw_value)
        if variable in found:
            value = found[variable]
            if not value.strip():
                if required:
                    raise ConfigError(f"{what} sets {variable} to an empty value")
                return None
            return value
        if not required:
            return None
        raise ConfigError(f"{what} does not set {variable}")

    value = strip_line_ending(text)
    if not value.strip():
        raise ConfigError(f"{what} is empty")
    return value


def load_secret(
    variable: str,
    env: Mapping[str, str],
    *,
    credential: str | None = None,
    required: bool = True,
) -> str | None:
    """Resolve one secret through the ranked contract, or ``None`` when unset.

    Precedence (highest first):

    1. ``env[variable]`` - an explicit environment value;
    2. ``env[variable + "_FILE"]`` - a file whose contents are the value;
    3. ``$CREDENTIALS_DIRECTORY/<credential>`` - systemd's ``LoadCredential``;
    4. ``None`` - leave the variable unset so :meth:`Settings.from_env` applies
       its own default (or its own "required" refusal).

    Sources 1 and 2 are *present* or *absent*, and "present but blank" is a
    refusal in both: a deployment that named an explicit value or a file path
    and supplied nothing is malformed, not unconfigured. Because those refusals
    are raised before the next branch runs, a blank higher-precedence source can
    never resolve through a lower one (M1-R4-001). Only a genuinely absent key
    (`None`) steps down the rank, which is what keeps the documented rotation
    path - replace ``$CREDENTIALS_DIRECTORY/<credential>`` and restart - working.

    ``credential`` is the name the unit used in ``LoadCredential=`` and defaults
    to the mapping in :data:`CREDENTIAL_NAMES`, so the caller never has to
    repeat the spelling. The file's contents are used minus a single trailing
    newline, and an **empty** file is refused rather than treated as "unset":
    a zero-byte ``stt-hub.token`` is a broken deployment, and starting with no
    client token would either refuse every request or (worse) authenticate
    against a default that should not exist.

    A ``_FILE`` value that is set but **blank** is a hard error: the deployment
    said "read this variable from a file" and did not say which. It is refused
    *before* the credential-directory branch is considered, so a malformed
    higher-precedence source can never fall through to an older credential
    (M1-R4-001). An explicit non-blank path whose *file* is empty or missing
    remains a refusal too: that is a deployment that pointed at something
    broken.

    ``required`` carries the source's own required/optional contract into the
    file and credential branches rather than leaving it to the caller:

    * ``required=True`` (client token, upstream token, Garage access key): a
      multi-key document that does not name the variable is a refusal. Half a
      credential is a broken deployment, not a configuration.
    * ``required=False`` (Garage session token, whose absence is the normal
      "long-lived credentials" deployment): a multi-key document that does not
      name the variable means *unset*, and so does an empty value for it. Both
      are the same statement and both return ``None``.

    This is the loader-side half of the required/optional contract documented in
    ``docs/m1/runbook.md`` section 3.1; ``Settings.from_env`` passes the flag
    through instead of catching an error and re-interpreting it, so the meaning
    of "optional" has exactly one implementation.
    """
    direct = env.get(variable)
    if direct is not None and direct.strip():
        return direct
    if direct is not None:
        # Present but blank: the deployment named the variable and supplied
        # nothing. It is refused **here**, before the ``_FILE`` and
        # credential-directory branches run, so a blank explicit value can never
        # silently fall through to a stale lower-precedence credential (a
        # rotation that looks applied and was not). Absence - the key not being
        # in the mapping at all - is the only thing that steps down the rank.
        raise ConfigError(f"{variable} must be a non-empty string")

    file_var = variable + FILE_SUFFIX
    file_path = env.get(file_var)
    if file_path is not None and not file_path.strip():
        # Present but blank is not the same statement as absent: the deployment
        # selected the file source and named no file. Refusing here - before the
        # credential directory is consulted - is what stops a blank explicit
        # source from silently resolving to a stale credential-directory value.
        raise ConfigError(f"{file_var} must not be empty when it is set")
    if file_path is not None:
        name = Path(file_path).name
        text = _read_text_file(Path(file_path), what=f"secret file {name}")
        return _value_from_file(
            text, variable, what=f"secret file {name}", required=required
        )

    credentials_dir = env.get(CREDENTIALS_DIR_VAR)
    if credentials_dir:
        name = credential
        if name is None:
            for candidate_name, candidate_var in CREDENTIAL_NAMES.items():
                if candidate_var == variable:
                    name = candidate_name
                    break
        if name is not None:
            candidate = Path(credentials_dir) / name
            if candidate.exists():
                text = _read_text_file(candidate, what=f"credential {name}")
                return _value_from_file(
                    text, variable, what=f"credential {name}", required=required
                )

    return None
