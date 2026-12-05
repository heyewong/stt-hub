"""Facade runtime configuration (PRD section 9).

Every value comes from the environment (or a systemd/secret-file injected
environment); nothing is read at import time and there is no network probe, no
``.env`` parsing and no second configuration source. Tests call
:meth:`Settings.from_env` with an explicit mapping, so no test depends on the
developer's shell.

Design notes:

* ``STT_HUB_SINGLE_PROCESS`` must be *explicitly* ``true``. M1 is deployed as
  one process with one active dispatcher (PRD section 1.1); a missing value is
  rejected exactly like ``false`` so a deployment can never acquire the
  multi-worker assumption by forgetting the variable.
* ``WEB_CONCURRENCY``/``UVICORN_WORKERS`` greater than 1 are also rejected.
  Multiple uvicorn workers or replicas are not a supported configuration knob -
  they are an unsupported topology, and the failure is a start-up refusal rather
  than a warning (PRD sections 1.1 and 6).
* ``redacted()`` and ``__repr__`` never expose a token: only a short sha256
  prefix identifies a configured secret (PRD section 5, A15).
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import Any, Mapping

__all__ = [
    "ConfigError",
    "Settings",
    "TRUE_VALUES",
    "FALSE_VALUES",
    "MULTI_PROCESS_ENV_VARS",
    "DEFAULT_MODEL_NAME",
    "DEFAULT_DISPATCH_MAX_ATTEMPTS",
    "DEFAULT_RECONCILE_INTERVAL_SECONDS",
    "DEFAULT_OUTBOX_PROCESSING_STALE_SECONDS",
    "DEFAULT_CLEANUP_INTERVAL_SECONDS",
    "DEFAULT_NATS_MAX_BYTES",
    "DEFAULT_NATS_MAX_MSGS",
    "DEFAULT_NATS_MAX_AGE_SECONDS",
    "DEFAULT_NATS_DUPLICATE_WINDOW_SECONDS",
    "DEFAULT_NATS_MAX_DELIVER",
    "DEFAULT_NATS_ACK_WAIT_SECONDS",
    "DEFAULT_NATS_NAK_DELAY_SECONDS",
    "DEFAULT_NATS_PUBLISH_TIMEOUT_SECONDS",
    "DEFAULT_NATS_CONNECT_TIMEOUT_SECONDS",
    "DEFAULT_COMMAND_MAX_BYTES",
    "DEFAULT_OUTBOX_MAX_PENDING",
    "DEFAULT_OPERATOR_BROKER_SAMPLE_SECONDS",
    "DEFAULT_OPERATOR_MAX_JOBS",
    "DEFAULT_PUBLISH_INTERVAL_SECONDS",
    "DEFAULT_NATS_MAX_RECONNECT_ATTEMPTS",
    "DEFAULT_NATS_RECONNECT_TIME_WAIT_SECONDS",
    "DEFAULT_SPEECH_SYNC_WAIT_SECONDS",
    "DEFAULT_OPENAI_SYNC_MODE",
    "DEFAULT_OPENAI_SYNC_WAIT_SECONDS",
    "OPENAI_SYNC_MODES",
]


class ConfigError(RuntimeError):
    """Invalid or missing facade configuration: start-up must be refused.

    The message names the variable and the reason and never carries a value, so
    a token can never leak through a start-up failure.
    """


#: Values accepted for boolean variables. Anything else is a hard error: a
#: typo like ``STT_HUB_SINGLE_PROCESS=yes`` must not silently become ``False``.
TRUE_VALUES = frozenset({"true"})
FALSE_VALUES = frozenset({"false"})

#: Environment variables that ask uvicorn/gunicorn for more than one process.
#: Any value above 1 is refused (see :func:`Settings.from_env`).
MULTI_PROCESS_ENV_VARS = ("WEB_CONCURRENCY", "UVICORN_WORKERS")

#: Variable names, exactly as frozen in PRD section 9.
ENV_CLIENT_TOKEN = "STT_HUB_CLIENT_TOKEN"
ENV_CLIENT_ID = "STT_HUB_CLIENT_ID"
ENV_DB = "STT_HUB_DB"
ENV_STORAGE = "STT_HUB_STORAGE"
ENV_NYRALEI_BASE_URL = "STT_HUB_NYRALEI_BASE_URL"
ENV_NYRALEI_TOKEN = "STT_HUB_NYRALEI_TOKEN"
ENV_NYRALEI_VERSION = "STT_HUB_NYRALEI_VERSION"
ENV_NYRALEI_TIMEOUT_SECONDS = "STT_HUB_NYRALEI_TIMEOUT_SECONDS"
ENV_MAX_UPLOAD_BYTES = "STT_HUB_MAX_UPLOAD_BYTES"
ENV_MAX_URL_BYTES = "STT_HUB_MAX_URL_BYTES"
ENV_DISPATCH_INTERVAL_SECONDS = "STT_HUB_DISPATCH_INTERVAL_SECONDS"
ENV_UNCERTAINTY_TTL_SECONDS = "STT_HUB_UNCERTAINTY_TTL_SECONDS"

#: Not in the PRD section 9 list. WP5 (dispatcher/outbox/reconcile) needs three
#: bounds the PRD describes behaviourally but names no variable for:
#:
#: * ``STT_HUB_DISPATCH_MAX_ATTEMPTS`` - PRD section 7 requires that a
#:   provably-not-sent submit failure is retried, but "how often" is not stated.
#: * ``STT_HUB_RECONCILE_INTERVAL_SECONDS`` - PRD sections 3 and 7 require a
#:   ``reconcile_after`` deadline but name no polling cadence.
#: * ``STT_HUB_OUTBOX_PROCESSING_STALE_SECONDS`` - PRD section 6 requires
#:   start-up recovery of ``processing`` outbox items that are "超时" (timed
#:   out) but names no threshold.
#:
#: All three additions are recorded in ``docs/evidence/m1/wp5.md``.
ENV_DISPATCH_MAX_ATTEMPTS = "STT_HUB_DISPATCH_MAX_ATTEMPTS"
ENV_RECONCILE_INTERVAL_SECONDS = "STT_HUB_RECONCILE_INTERVAL_SECONDS"
ENV_OUTBOX_PROCESSING_STALE_SECONDS = "STT_HUB_OUTBOX_PROCESSING_STALE_SECONDS"
ENV_INPUT_RETENTION_DAYS = "STT_HUB_INPUT_RETENTION_DAYS"
ENV_RESULT_RETENTION_DAYS = "STT_HUB_RESULT_RETENTION_DAYS"

#: Not in the PRD section 9 list. WP7 (cancel/observability/cleanup) needs three
#: values the PRD describes behaviourally but names no variable for:
#:
#: * ``STT_HUB_CLEANUP_INTERVAL_SECONDS`` - PRD section 9 requires retention
#:   cleanup but names no scan cadence. Default ``900`` (15 minutes): retention
#:   is expressed in days, so a quarter-hourly scan is already far finer than the
#:   policy it enforces while costing one ``stat`` walk per interval.
#: * ``STT_HUB_STORAGE_HIGH_WATER_BYTES`` - PRD section 9 requires a high-water
#:   refusal (``507 storage_full``) but names no threshold. Default ``0`` =
#:   **unlimited**: a facade that has not been told its capacity must not invent
#:   one and start refusing uploads. A deployment sets it to a fraction of the
#:   volume it actually has.
#: * ``STT_HUB_STORAGE_HIGH_WATER_FLOOR_BYTES`` - a size below which the
#:   high-water line is not evaluated at all. Default ``0`` (no floor) for the
#:   same "do not invent a number" reason; operational tooling can use it to keep
#:   a tiny staging root from tripping a production-shaped threshold.
#:
#: All three additions are recorded in ``docs/evidence/m1/wp7.md``.
ENV_CLEANUP_INTERVAL_SECONDS = "STT_HUB_CLEANUP_INTERVAL_SECONDS"
ENV_STORAGE_HIGH_WATER_BYTES = "STT_HUB_STORAGE_HIGH_WATER_BYTES"
ENV_STORAGE_HIGH_WATER_FLOOR_BYTES = "STT_HUB_STORAGE_HIGH_WATER_FLOOR_BYTES"
ENV_ALLOWED_SOURCE_HOSTS = "STT_HUB_ALLOWED_SOURCE_HOSTS"
ENV_GARAGE_ENDPOINT = "STT_HUB_GARAGE_ENDPOINT"
ENV_GARAGE_BUCKET = "STT_HUB_GARAGE_BUCKET"
ENV_SINGLE_PROCESS = "STT_HUB_SINGLE_PROCESS"

#: J3 (JetStream transport). The task stream/consumer contract, its capacity and
#: retention bounds, and the publisher's own limits. All of them are declared
#: here because PRD section 8 requires the deployment to state stream/consumer
#: names, message size, MaxBytes/MaxAge, the outbox bound and the offline
#: recovery window explicitly. Defaults are conservative *bounds*, not promises.
#:
#: ``STT_HUB_JS_PUBLISHER_ENABLED`` is the single switch and, **after the J5
#: cutover, it defaults to ``true``**: the public create paths write
#: ``kind='command'``, so a production entrypoint with the switch off would have
#: **no outbox consumer at all** - the exact "no consumer" shape H1 exists to
#: remove. ``false`` is therefore an *explicit* posture (a read-only/rollback
#: instance that accepts work but publishes nothing), and the production
#: entrypoint refuses to start when the publisher is on without a broker URL.
#: ``stt_hub.server.jetstream.assert_single_active_consumer`` still fails closed
#: if a deployment ever enables both consumers.
ENV_NATS_URL = "STT_HUB_NATS_URL"
ENV_NATS_STREAM = "STT_HUB_NATS_STREAM"
ENV_NATS_CONSUMER = "STT_HUB_NATS_CONSUMER"
ENV_NATS_SUBJECT = "STT_HUB_NATS_SUBJECT"
ENV_NATS_MAX_BYTES = "STT_HUB_NATS_MAX_BYTES"
ENV_NATS_MAX_MSGS = "STT_HUB_NATS_MAX_MSGS"
ENV_NATS_MAX_AGE_SECONDS = "STT_HUB_NATS_MAX_AGE_SECONDS"
ENV_NATS_DUPLICATE_WINDOW_SECONDS = "STT_HUB_NATS_DUPLICATE_WINDOW_SECONDS"
ENV_NATS_MAX_DELIVER = "STT_HUB_NATS_MAX_DELIVER"
ENV_NATS_ACK_WAIT_SECONDS = "STT_HUB_NATS_ACK_WAIT_SECONDS"
ENV_NATS_NAK_DELAY_SECONDS = "STT_HUB_NATS_NAK_DELAY_SECONDS"
ENV_NATS_PUBLISH_TIMEOUT_SECONDS = "STT_HUB_NATS_PUBLISH_TIMEOUT_SECONDS"
ENV_NATS_CONNECT_TIMEOUT_SECONDS = "STT_HUB_NATS_CONNECT_TIMEOUT_SECONDS"
#: Client-level reconnect bounds (J3 declaration closed by J5): how many times
#: the nats client reconnects on its own and how long it waits between tries.
#: The publisher's on-demand reconnect is a second layer, so these bound the
#: client, not the recovery story.
ENV_NATS_MAX_RECONNECT_ATTEMPTS = "STT_HUB_NATS_MAX_RECONNECT_ATTEMPTS"
ENV_NATS_RECONNECT_TIME_WAIT_SECONDS = "STT_HUB_NATS_RECONNECT_TIME_WAIT_SECONDS"
ENV_COMMAND_MAX_BYTES = "STT_HUB_COMMAND_MAX_BYTES"
ENV_OUTBOX_MAX_PENDING = "STT_HUB_OUTBOX_MAX_PENDING"
ENV_JS_PUBLISHER_ENABLED = "STT_HUB_JS_PUBLISHER_ENABLED"
#: J5: the production publisher pass cadence. One bounded poll of the
#: ``kind='command'`` outbox, not a delivery schedule - the broker still owns
#: redelivery, and the publisher claims nothing while it is draining.
ENV_PUBLISH_INTERVAL_SECONDS = "STT_HUB_PUBLISH_INTERVAL_SECONDS"

# --------------------------------------------------------------------------- #
# J4: internal Worker HTTP v1 (Server side of the protocol)
# --------------------------------------------------------------------------- #
#
# These are the *Server's* view of the single Worker: the identity it accepts and
# the secret it compares (constant time, hash to hash), plus the payload and
# observation bounds protocol-v1 sections 3/10/12 name. The Worker process has
# its own variables (``STT_HUB_SERVER_URL``, ``STT_HUB_STALL_TIMEOUT_SECONDS``,
# ...): those are read by ``stt_hub.worker.config``, not here, because the Server
# never needs the broker URL, the backend or the stall budget.
#: Worker identity accepted on ``X-Worker-Id``. Single Worker (ADR-0002): this
#: is a configured identity, not a database table (schema-design O5).
ENV_WORKER_ID = "STT_HUB_WORKER_ID"
#: Worker secret, compared as ``sha256`` against the presented bearer token. No
#: default: an unset secret makes ``/internal/v1`` answer 401 (fail closed)
#: rather than accepting any caller.
ENV_WORKER_TOKEN = "STT_HUB_WORKER_TOKEN"
#: Ordinary internal JSON body ceiling (protocol-v1 section 3).
ENV_INTERNAL_JSON_MAX_BYTES = "STT_HUB_INTERNAL_JSON_MAX_BYTES"
#: Inline result ceiling (protocol-v1 sections 3/8). Keep it in step with
#: the execution-store module's own inline gate, which is the authority.
ENV_MAX_INLINE_RESULT_BYTES = "STT_HUB_MAX_INLINE_RESULT_BYTES"
#: Streamed ``result-artifact`` ceiling.
ENV_MAX_RESULT_ARTIFACT_BYTES = "STT_HUB_MAX_RESULT_ARTIFACT_BYTES"
#: ``last_seen_at`` staleness threshold: past this, a panel must show
#: ``offline``/``unknown`` - never ``healthy``/0 (protocol-v1 section 3.1).
ENV_WORKER_STALE_SECONDS = "STT_HUB_WORKER_STALE_SECONDS"
#: Lifetime of one short-lived source authorization (protocol-v1 section 7).
ENV_SOURCE_GRANT_TTL_SECONDS = "STT_HUB_SOURCE_GRANT_TTL_SECONDS"
#: J5: signing secret for the short-lived source-content grant. Optional: when
#: unset the Worker token is used, and when neither is configured the Server
#: issues no grant and the internal source route answers ``source_unavailable``
#: (fail closed - it never serves bytes it cannot authorize).
ENV_SOURCE_GRANT_SECRET = "STT_HUB_SOURCE_GRANT_SECRET"

#: Not in the PRD section 9 list. WP3 part 2 requires "presigned passthrough by
#: default, controlled relay as the fallback" but the PRD names no switch for it;
#: these six variables are that switch plus the credential material. All six are
#: records in ``docs/evidence/m1/wp3.md`` (WP3 part 2).
ENV_GARAGE_MODE = "STT_HUB_GARAGE_MODE"
ENV_GARAGE_REGION = "STT_HUB_GARAGE_REGION"
ENV_GARAGE_PRESIGN_TTL_SECONDS = "STT_HUB_GARAGE_PRESIGN_TTL_SECONDS"
ENV_GARAGE_PATH_STYLE = "STT_HUB_GARAGE_PATH_STYLE"
ENV_GARAGE_ACCESS_KEY = "STT_HUB_GARAGE_ACCESS_KEY"
ENV_GARAGE_SECRET_KEY = "STT_HUB_GARAGE_SECRET_KEY"
ENV_GARAGE_SESSION_TOKEN = "STT_HUB_GARAGE_SESSION_TOKEN"

#: Not in the PRD section 9 list: PRD section 4.2 makes ``model`` optional on
#: create without naming a default. This variable supplies that default; the
#: addition is recorded in ``docs/evidence/m1/wp2.md`` (WP2 part 2).
ENV_DEFAULT_MODEL = "STT_HUB_DEFAULT_MODEL"

#: Not in the PRD section 9 list: PRD section 9 requires an HTTP client that the
#: source relay can control (timeouts, no automatic redirect following, a
#: streamed body) but names no variable for the timeouts. Both are additions,
#: recorded in ``docs/evidence/m1/wp3.md`` (WP3 part 1).
ENV_SOURCE_CONNECT_TIMEOUT_SECONDS = "STT_HUB_SOURCE_CONNECT_TIMEOUT_SECONDS"
ENV_SOURCE_TIMEOUT_SECONDS = "STT_HUB_SOURCE_TIMEOUT_SECONDS"

#: PRD section 9 Extended list: the opt-in for standard OpenAI **synchronous**
#: wire compatibility. M1 does not implement the synchronous path at all (it is
#: Extended, acceptance matrix E02), so this variable exists only so that a
#: deployment which turns it on is *refused* explicitly rather than silently
#: served the asynchronous Job. Default ``false``; ``true`` makes every
#: ``POST /v1/audio/transcriptions`` answer ``400 unsupported_option``. Recorded
#: in ``docs/evidence/m1/wp6.md`` (WP6).
ENV_OPENAI_SYNC_ENABLED = "STT_OPENAI_SYNC_ENABLED"

#: PRD section 9 Extended: the explicit opt-in for the synchronous OpenAI-shaped
#: profile.  ``async`` keeps the frozen ``202`` behaviour, ``refuse`` keeps the
#: legacy explicit refusal, and ``sync`` waits for the canonical Job and renders
#: its persisted result.  The mode variable takes precedence over the legacy
#: boolean so existing deployments keep their documented meaning.
ENV_OPENAI_SYNC_MODE = "STT_OPENAI_SYNC_MODE"
OPENAI_SYNC_MODES = frozenset({"async", "refuse", "sync"})
DEFAULT_OPENAI_SYNC_MODE = "async"

#: PRD section 9 Extended: upper bound for the synchronous OpenAI wait.  It is a
#: consumer wait budget, not an execution timeout; expiry leaves the canonical
#: Job queued or processing.
ENV_OPENAI_SYNC_TIMEOUT_SECONDS = "STT_OPENAI_SYNC_TIMEOUT_SECONDS"
DEFAULT_OPENAI_SYNC_WAIT_SECONDS = 30.0

# J10 MiniMax-style synchronous profile: an upper bound for waiting on an
# already durable canonical Job.  A timeout never cancels or fails that Job.
ENV_SPEECH_SYNC_WAIT_SECONDS = "STT_HUB_SPEECH_SYNC_WAIT_SECONDS"

#: J7: the **operator** credential. It is a third principal, deliberately
#: separate from the client token (owner-scoped public API) and the Worker token
#: (``/internal/v1``): the read-only operations panel is authenticated against
#: this value only, and no client or Worker credential can reach it
#: (PRD section 7, C03/C06, acceptance B11/B12). Absent means "this deployment
#: has no operator surface": every ``/operator`` request answers 401, which is
#: the fail-closed reading of "no credential configured" - never a default
#: allow. ``_require_optional_secret`` still refuses a *blank* value, because an
#: empty assignment is a deployment that named the variable and supplied
#: nothing.
ENV_OPERATOR_TOKEN = "STT_HUB_OPERATOR_TOKEN"
#: J7: how long a Worker observation may be silent before the panel must show
#: ``offline`` instead of its last reported phase. Defaults to the Worker's own
#: staleness threshold (``STT_HUB_WORKER_STALE_SECONDS``) so the panel and the
#: protocol agree on what "stale" means unless an operator deliberately differs.
ENV_OPERATOR_STALE_SECONDS = "STT_HUB_OPERATOR_STALE_SECONDS"
#: J7: how often the read-only broker observation is refreshed, in seconds
#: (``0`` disables it), and the panel's own job-list page cap. Neither touches
#: the public list contract (``STT_HUB_*_LIST_LIMIT`` is unchanged).
ENV_OPERATOR_BROKER_SAMPLE_SECONDS = "STT_HUB_OPERATOR_BROKER_SAMPLE_SECONDS"
ENV_OPERATOR_MAX_JOBS = "STT_HUB_OPERATOR_MAX_JOBS"

#: Default ``model`` when a create request omits one. Matches the canonical
#: example in PRD section 4.1, so the documented Job shape is what an omitting
#: client actually receives.
DEFAULT_MODEL_NAME = "whisperx-large-v3"

# J10 synchronous consumer wait budget.  This is deliberately bounded and is
# not an execution timeout: when it expires the canonical Job remains queued or
# processing and can be read through the native async API.
DEFAULT_SPEECH_SYNC_WAIT_SECONDS = 30.0

#: Default number of facade dispatch attempts before a provably-not-sent submit
#: is declared failed. Five is the task-book default for WP5. The counter is
#: ``jobs.dispatch_attempts`` (facade dispatches, per PRD section 4.2), and the
#: bound only ever applies to the *safe* failure class
#: (``NyraleiNotSentError``): an uncertain submit is never re-attempted at any
#: attempt count, so this number can never cause a duplicate GPU job.
DEFAULT_DISPATCH_MAX_ATTEMPTS = 5

#: Default reconciliation polling interval, in seconds. Used as the base
#: backoff between ``reconcile_after`` deadlines once a job is being
#: reconciled (see ``reconciler.py`` for the growth rule) and as the idle sleep
#: of the dispatcher loop when there is no outbox work.
DEFAULT_RECONCILE_INTERVAL_SECONDS = 5.0

#: Default age, in seconds, at which a ``processing`` outbox item is considered
#: abandoned by a dead process and re-queued at start-up (PRD section 6:
#: "进程启动扫描超时的 processing item"). An item younger than this is assumed
#: to belong to a dispatcher that is still working, which matters because the
#: recovery is not fenced: it must not steal work from a live single dispatcher.
DEFAULT_OUTBOX_PROCESSING_STALE_SECONDS = 60.0

#: Default interval between retention cleanup scans, in seconds (WP7). Fifteen
#: minutes: retention is configured in **days**, so a scan this frequent is
#: already far finer than the policy it enforces, while one walk of the storage
#: tree per interval is negligible I/O. The value is a *schedule*, not a policy -
#: changing it changes only how quickly a retained artifact disappears, never
#: whether one should.
DEFAULT_CLEANUP_INTERVAL_SECONDS = 900.0

# --------------------------------------------------------------------------- #
# J3 defaults: JetStream task transport
# --------------------------------------------------------------------------- #

#: Stream capacity, 256 MiB / 100k messages. These are *refusal* thresholds, not
#: discard thresholds: the stream is declared ``discard=NEW``, so reaching them
#: produces an observable publish refusal and the oldest pending command stays
#: exactly where it is (PRD section 8).
DEFAULT_NATS_MAX_BYTES = 268_435_456
DEFAULT_NATS_MAX_MSGS = 100_000

#: Stream retention, 7 days. PRD section 8: ``MaxAge`` must not be shorter than
#: the declared offline-recovery window, so the default matches the length of
#: time a Worker may be offline and still find its command.
DEFAULT_NATS_MAX_AGE_SECONDS = 604_800.0

#: JetStream ``Nats-Msg-Id`` dedup window, 2 minutes (the broker's own default).
#: A finite window *optimisation* only - C02 makes the durable command/attempt
#: rules, not this number, the correctness argument for a duplicate.
DEFAULT_NATS_DUPLICATE_WINDOW_SECONDS = 120.0

#: Delivery contract: at most 5 deliveries, 60 second ACK-wait window, and one
#: unacknowledged message at a time (Worker concurrency 1, C02). The ACK-wait
#: window is the Worker's to renew (``in-progress``); it is never renewed by the
#: Server and never extended to hide a stalled pipeline (protocol-v1 section 10).
DEFAULT_NATS_MAX_DELIVER = 5
DEFAULT_NATS_ACK_WAIT_SECONDS = 60.0
DEFAULT_NATS_NAK_DELAY_SECONDS = 5.0

#: Publisher bounds: one puback timeout, one connect timeout, the command
#: message budget (protocol-v1 section 2), and the ``kind='command'`` outbox
#: backlog bound the J5 create path consults.
DEFAULT_NATS_PUBLISH_TIMEOUT_SECONDS = 5.0
DEFAULT_NATS_CONNECT_TIMEOUT_SECONDS = 5.0
#: Client-level reconnect bounds. These are the values the J3 transport shipped
#: with as literals; J5 declares them so a deployment can state them and
#: ``.env.example`` can name the real numbers.
DEFAULT_NATS_MAX_RECONNECT_ATTEMPTS = 5
DEFAULT_NATS_RECONNECT_TIME_WAIT_SECONDS = 0.5
DEFAULT_COMMAND_MAX_BYTES = 4096
DEFAULT_OUTBOX_MAX_PENDING = 10_000
#: Seconds between two publish passes in the production Server process. Small
#: enough that a freshly created Job reaches the broker promptly, large enough
#: that an idle process is not a busy loop. It bounds *publisher latency*, never
#: delivery: a pass that finds nothing to publish costs one indexed read.
DEFAULT_PUBLISH_INTERVAL_SECONDS = 0.5

# --------------------------------------------------------------------------- #
# J4 defaults: internal Worker HTTP v1
# --------------------------------------------------------------------------- #

#: Ordinary internal JSON ceiling, 64 KiB (protocol-v1 section 3). ``progress``
#: and ``worker/status`` are capped tighter by the route itself (8 KiB): they are
#: small observation documents, and a large body there is a caller bug.
DEFAULT_INTERNAL_JSON_MAX_BYTES = 65_536

#: Inline result ceiling, 1 MiB (protocol-v1 section 3/8). Mirrors
#: the execution-store module's own gate; the store remains the authority.
DEFAULT_MAX_INLINE_RESULT_BYTES = 1_048_576

#: Streamed artifact ceiling, 8 MiB. Larger than the inline budget because this
#: is the path a big result is supposed to take; the Server still refuses a body
#: past this instead of writing it, and the canonical result is never broadcast
#: through the broker (PRD section 6).
DEFAULT_MAX_RESULT_ARTIFACT_BYTES = 8_388_608

#: ``last_seen_at`` staleness threshold, 60 seconds (protocol-v1 section 3.1).
#: Read-time derivation only: nothing is written when it lapses, and there is no
#: scanner that flips a row to ``offline``.
DEFAULT_WORKER_STALE_SECONDS = 60.0

# --------------------------------------------------------------------------- #
# J7 defaults: read-only operator panel
# --------------------------------------------------------------------------- #

#: Interval between read-only broker observation samples, 30 seconds. The
#: sampler opens its own *client* connection and calls only the read-only
#: ``stream_info``/``consumer_info`` paths; it never publishes, claims, ACKs or
#: declares a stream. 30 seconds keeps the panel's broker numbers fresh without
#: making the panel a second broker consumer, and ``0`` disables it entirely
#: (the panel then reports broker metrics as ``unknown``).
DEFAULT_OPERATOR_BROKER_SAMPLE_SECONDS = 30.0

#: Maximum jobs the operator list returns in one response, 500. The panel is a
#: human view of a single-NAS deployment, not a reporting API: a bounded page
#: laid out oldest-first with explicit truncation is more useful (and more
#: honest about being a page) than an unbounded table.
DEFAULT_OPERATOR_MAX_JOBS = 500

#: Source grant lifetime, 5 minutes (protocol-v1 section 7). Deliberately short:
#: the authorization only has to survive from "begin" to "the first byte", and a
#: Worker that needs it again asks for a fresh one.
DEFAULT_SOURCE_GRANT_TTL_SECONDS = 300.0

#: Default connect timeout for a URL source relay, in seconds. Deliberately
#: short: a source host that cannot complete a TCP/TLS handshake in ten seconds
#: is not a source this facade should be waiting on before it has even started
#: to receive bytes.
DEFAULT_SOURCE_CONNECT_TIMEOUT_SECONDS = 10.0

#: Default overall deadline for one URL relay, in seconds. Bounds the whole
#: download (connect, headers and body), which is what keeps a deliberately slow
#: origin from occupying a request thread indefinitely.
DEFAULT_SOURCE_TIMEOUT_SECONDS = 120.0

#: How the facade sources a Garage object (PRD section 4.2). ``passthrough``
#: (the default) downloads nothing: the dispatcher presigns a URL at submit time
#: and hands it upstream as the multipart ``audio_url``. ``relay`` makes the
#: facade download the object into its own storage first, which is the fallback
#: the PRD reserves for the case where the pinned upstream cannot take a URL.
GARAGE_MODE_PASSTHROUGH = "passthrough"
GARAGE_MODE_RELAY = "relay"
GARAGE_MODES = (GARAGE_MODE_PASSTHROUGH, GARAGE_MODE_RELAY)

#: Default signing region for Garage. Garage is S3-compatible and ignores the
#: region for routing, but SigV4 requires *some* region in the credential scope,
#: and Garage's own documentation uses ``garage``; using it keeps the generated
#: URLs recognisable in an operator's logs and identical to what the Garage CLI
#: produces.
DEFAULT_GARAGE_REGION = "garage"

#: Default lifetime of a presigned URL, in seconds. Deliberately short: the URL
#: only has to survive from "dispatcher signs it" to "upstream starts fetching",
#: and a leaked short-lived URL is a much smaller problem than a leaked long-lived
#: one. Fifteen minutes leaves room for a retry without being a standing grant.
DEFAULT_GARAGE_PRESIGN_TTL_SECONDS = 900

#: Garage deployments expose buckets both as ``host/bucket/key`` (path style) and
#: as ``bucket.host/key`` (virtual host). Path style is the default because it
#: works with any host name, including the plain IP/Tailscale name an operator
#: configures, whereas virtual-host style requires wildcard DNS.
DEFAULT_GARAGE_PATH_STYLE = True

#: Secret-bearing fields. ``repr``/``redacted`` replace their value with a
#: fingerprint; the plaintext is only reachable through the attribute itself.
SECRET_FIELDS = (
    "client_token",
    "nyralei_token",
    "garage_access_key",
    "garage_secret_key",
    "garage_session_token",
    "worker_token",
    # J5: the source-grant signing key. It is a secret in exactly the same sense
    # as the Worker token (a forged grant authorizes a source read), and
    # ``secrets.SECRET_VARIABLES`` already lists its environment variable - so
    # leaving it out here was a redaction hole, not a design choice.
    "source_grant_secret",
    # J7: the operator credential of the read-only panel. It is a secret in the
    # same sense as the client and Worker tokens, so it is excluded from
    # ``repr``/``redacted`` and reported as a fingerprint only.
    "operator_token",
)

#: Number of hex characters kept when fingerprinting a secret. Twelve hex
#: characters identify a rotation without making the fingerprint a secret.
_FINGERPRINT_CHARS = 12


def _require(env: Mapping[str, str], name: str) -> str:
    """Return a required non-empty variable, or raise :class:`ConfigError`."""
    raw = env.get(name)
    if raw is None:
        raise ConfigError(f"{name} is required but not set")
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"{name} must be a non-empty string")
    return raw.strip()


def _optional(env: Mapping[str, str], name: str) -> str | None:
    """Read an optional string variable.

    "Optional" means **absent**, not *blank*. ``None`` - the key is not in the
    mapping at all - is the one and only representation of "the operator
    configured nothing". A key that is present with an empty or whitespace-only
    value is a malformed explicit value and refuses start-up.

    That strictness is deliberate: it is what keeps a higher-precedence source
    fail-closed. A deployment mechanism that wants to express "unset" must leave
    the key out, or render it as YAML ``null`` (which docker turns into "no
    value"); it must not pass ``""``. The published base Compose file does
    exactly that, so a rendered artifact never has to be filtered before the
    loader sees it (M1-R3-001) and ``STT_HUB_CLIENT_ID=""`` /
    ``STT_HUB_ALLOWED_SOURCE_HOSTS=""`` are refusals again (M1-R4-001).

    Required values fail closed too, through :func:`_require`, which refuses
    absent *and* empty. The strict *empty assignment* rule of the
    environment-file grammar is likewise unchanged - ``read_env_file`` refuses
    ``KEY=`` in ``STT_HUB_ENV_FILE``/``/etc/stt-hub/stt-hub.env`` because
    omitting the line is how that file expresses "use the default".

    The one place "present but empty" means *unset* is a **multi-key secret
    document** that omits, or writes empty, the single documented-optional
    member (the Garage session token). That rule lives in
    :func:`stt_hub.secrets.load_secret` behind ``required=False`` and is not a
    property of generic optional strings.
    """
    raw = env.get(name)
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        # An empty value is unambiguous here: the operator wrote the variable
        # and supplied nothing. Treating it as unset would silently change
        # behaviour (a client identity collapsing to `default`, an allowlist
        # collapsing to "no URL source"), so it is refused.
        raise ConfigError(f"{name} must not be empty when it is set")
    return raw.strip()


def _require_secret(env: Mapping[str, str], name: str) -> str:
    """Resolve a **required** secret through the ranked secret contract.

    A secret may arrive as an explicit ``<VAR>``, as ``<VAR>_FILE``, or (for
    systemd) from ``$CREDENTIALS_DIRECTORY``; :func:`stt_hub.secrets.load_secret`
    is the one implementation of that order, so the deployment mechanisms cannot
    drift apart. The import is local because ``stt_hub.secrets`` imports
    :class:`ConfigError` from this module.
    """
    from stt_hub import secrets as secrets_module

    value = secrets_module.load_secret(name, env)
    if value is None or not value.strip():
        raise ConfigError(f"{name} is required but not set")
    return value.strip()


def _optional_secret(env: Mapping[str, str], name: str) -> str | None:
    """Resolve an optional secret through the same ranked contract.

    ``required=False`` is what makes "optional" mean one thing instead of being
    re-derived by this caller from an error message: the contract itself decides
    that a multi-key secret document which does not name this variable (or names
    it with an empty value) means *unset* rather than *broken*. That is the
    documented meaning of the only optional secrets M1 has - the Garage session
    token, and the upstream token on a Nyralei build that does not authenticate
    the facade-facing routes. Required secrets keep failing closed: they never
    reach this function.
    """
    from stt_hub import secrets as secrets_module

    value = secrets_module.load_secret(name, env, required=False)
    if value is None:
        return None
    if not value.strip():
        raise ConfigError(f"{name} must not be empty when it is set")
    return value.strip()


def _flag(env: Mapping[str, str], name: str, *, default: bool) -> bool:
    raw = env.get(name)
    if raw is None:
        return default
    value = raw.strip().lower() if isinstance(raw, str) else ""
    if value in TRUE_VALUES:
        return True
    if value in FALSE_VALUES:
        return False
    raise ConfigError(f"{name} must be 'true' or 'false'")


def _openai_sync_mode(env: Mapping[str, str]) -> str:
    """Read the explicit OpenAI sync mode; an unknown value is a hard error."""

    raw = env.get(ENV_OPENAI_SYNC_MODE)
    if raw is None:
        return DEFAULT_OPENAI_SYNC_MODE
    value = raw.strip().lower() if isinstance(raw, str) else ""
    if value not in OPENAI_SYNC_MODES:
        raise ConfigError(
            f"{ENV_OPENAI_SYNC_MODE} must be one of "
            + ", ".join(sorted(OPENAI_SYNC_MODES))
        )
    return value


def _positive_int(env: Mapping[str, str], name: str, *, default: int | None) -> int:
    raw = env.get(name)
    if raw is None:
        if default is None:
            raise ConfigError(f"{name} is required but not set")
        return default
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"{name} must be a positive integer")
    text = raw.strip()
    try:
        value = int(text, 10)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a positive integer") from exc
    if value <= 0:
        raise ConfigError(f"{name} must be a positive integer")
    return value


def _non_negative_int(env: Mapping[str, str], name: str, *, default: int) -> int:
    """Read an integer that may legitimately be zero (WP7 high-water values).

    Zero is a *meaning* here, not a missing value: for
    ``STT_HUB_STORAGE_HIGH_WATER_BYTES`` it means "no limit" and for
    ``STT_HUB_STORAGE_HIGH_WATER_FLOOR_BYTES`` it means "no floor". Reusing
    :func:`_positive_int` would therefore have made the documented "unlimited"
    default unreachable through the environment.
    """
    raw = env.get(name)
    if raw is None:
        return default
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"{name} must be a non-negative integer")
    try:
        value = int(raw.strip(), 10)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a non-negative integer") from exc
    if value < 0:
        raise ConfigError(f"{name} must be a non-negative integer")
    return value


def _positive_float(env: Mapping[str, str], name: str, *, default: float) -> float:
    raw = env.get(name)
    if raw is None:
        return default
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"{name} must be a positive number")
    text = raw.strip()
    try:
        value = float(text)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a positive number") from exc
    if not (value > 0) or value != value or value in (float("inf"), float("-inf")):
        raise ConfigError(f"{name} must be a positive number")
    return value


def _non_negative_float(env: Mapping[str, str], name: str, *, default: float) -> float:
    """Read a float that may legitimately be zero (the J7 broker sample cadence).

    ``0`` is a *meaning* here - "do not sample the broker at all, report its
    metrics as unknown" - so :func:`_positive_float` would make the documented
    off switch unreachable through the environment. A blank value is still a
    refusal: the deployment named the variable and supplied nothing.
    """
    raw = env.get(name)
    if raw is None:
        return default
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"{name} must be a non-negative number")
    try:
        value = float(raw.strip())
    except ValueError as exc:
        raise ConfigError(f"{name} must be a non-negative number") from exc
    if value < 0 or value != value or value in (float("inf"), float("-inf")):
        raise ConfigError(f"{name} must be a non-negative number")
    return value


def _garage_mode(env: Mapping[str, str]) -> str:
    """Read ``STT_HUB_GARAGE_MODE``: ``passthrough`` or ``relay``.

    An unknown value is a hard start-up error rather than a silent fallback: a
    typo like ``STT_HUB_GARAGE_MODE=passhtrough`` must not quietly turn a
    "download nothing" deployment into a "download every object" one, or the
    reverse.
    """
    raw = env.get(ENV_GARAGE_MODE)
    if raw is None:
        return GARAGE_MODE_PASSTHROUGH
    if not isinstance(raw, str) or not raw.strip():
        raise ConfigError(f"{ENV_GARAGE_MODE} must not be empty when it is set")
    value = raw.strip().lower()
    if value not in GARAGE_MODES:
        raise ConfigError(
            f"{ENV_GARAGE_MODE} must be one of: {', '.join(GARAGE_MODES)}"
        )
    return value


def _secret_fingerprint(value: str) -> str:
    """Short digest used to identify a configured secret without revealing it."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:_FINGERPRINT_CHARS]


@dataclass(frozen=True)
class Settings:
    """Immutable facade settings.

    Secrets are held as :class:`str` attributes but are excluded from ``repr``
    and replaced by a fingerprint in :meth:`redacted`.
    """

    client_token: str = field(repr=False)
    db_path: str = field(repr=False)
    storage_root: str = field(repr=False)
    nyralei_base_url: str
    client_id: str = "default"
    nyralei_token: str | None = field(default=None, repr=False)
    nyralei_version: str | None = None
    nyralei_timeout_seconds: float = 30.0
    max_upload_bytes: int = 262_144_000
    max_url_bytes: int = 2_147_483_648
    dispatch_interval_seconds: float = 1.0
    uncertainty_ttl_seconds: float = 900.0
    #: Facade dispatch attempts allowed for a provably-not-sent submit failure
    #: before the job is marked `failed` (WP5; see
    #: ``DEFAULT_DISPATCH_MAX_ATTEMPTS``).
    dispatch_max_attempts: int = DEFAULT_DISPATCH_MAX_ATTEMPTS
    #: Base reconciliation polling interval in seconds (WP5; see
    #: ``DEFAULT_RECONCILE_INTERVAL_SECONDS``).
    reconcile_interval_seconds: float = DEFAULT_RECONCILE_INTERVAL_SECONDS
    #: Age at which a `processing` outbox item is recovered at start-up (WP5;
    #: see ``DEFAULT_OUTBOX_PROCESSING_STALE_SECONDS``).
    outbox_processing_stale_seconds: float = DEFAULT_OUTBOX_PROCESSING_STALE_SECONDS
    input_retention_days: int = 7
    result_retention_days: int = 30
    #: Interval between retention cleanup scans, in seconds (WP7; see
    #: ``DEFAULT_CLEANUP_INTERVAL_SECONDS``).
    cleanup_interval_seconds: float = DEFAULT_CLEANUP_INTERVAL_SECONDS
    #: Storage high-water threshold in bytes above which new uploads and source
    #: fetches are refused with ``507 storage_full`` (PRD section 9). ``0`` - the
    #: default - means unlimited: an unconfigured facade must not invent a
    #: capacity and start refusing work. Existing jobs are unaffected either way.
    storage_high_water_bytes: int = 0
    #: Size below which the high-water threshold is not evaluated. ``0`` (the
    #: default) means "evaluate at any size". See
    #: ``ENV_STORAGE_HIGH_WATER_FLOOR_BYTES``.
    storage_high_water_floor_bytes: int = 0
    allowed_source_hosts: tuple[str, ...] = ()
    garage_endpoint: str | None = None
    garage_bucket: str | None = None
    single_process: bool = True
    #: ``passthrough`` (default) or ``relay`` - see ``GARAGE_MODE_PASSTHROUGH``.
    garage_mode: str = GARAGE_MODE_PASSTHROUGH
    #: SigV4 credential scope region for Garage presigning.
    garage_region: str = DEFAULT_GARAGE_REGION
    #: Lifetime of a generated presigned URL, in seconds.
    garage_presign_ttl_seconds: int = DEFAULT_GARAGE_PRESIGN_TTL_SECONDS
    #: ``True`` addresses objects as ``endpoint/bucket/key``; ``False`` uses
    #: ``bucket.endpoint/key``.
    garage_path_style: bool = DEFAULT_GARAGE_PATH_STYLE
    #: Garage credential material (secret; environment or secret file only).
    #: ``access_key`` is a public identifier but is still kept out of ``repr``:
    #: an access key id names a credential, and nothing needs it in a log line.
    garage_access_key: str | None = field(default=None, repr=False)
    garage_secret_key: str | None = field(default=None, repr=False)
    garage_session_token: str | None = field(default=None, repr=False)
    #: Default ``model`` for a create request that omits one (PRD 4.2 makes the
    #: field optional but names no default; see ``ENV_DEFAULT_MODEL``).
    default_model: str = DEFAULT_MODEL_NAME
    #: HTTP connect timeout for the URL source relay (WP3 part 1).
    source_connect_timeout_seconds: float = DEFAULT_SOURCE_CONNECT_TIMEOUT_SECONDS
    #: Overall HTTP deadline for one URL source relay (WP3 part 1).
    source_timeout_seconds: float = DEFAULT_SOURCE_TIMEOUT_SECONDS
    #: Permanent seam: the callable that turns a host name into its addresses.
    #: ``None`` means "use the process resolver" (``socket.getaddrinfo`` through
    #: ``source_adapters._resolve_host_addresses``), which is the production
    #: behaviour. The field exists so the app layer has an explicit injection
    #: point for a test resolver: nothing in ``app.py``/``intake.py`` hardcodes
    #: real resolution, and no test has to monkeypatch ``socket``. It is not a
    #: deployment knob (there is no environment variable for it), it is compared
    #: by identity in the dataclass like any other field, and it is excluded from
    #: ``repr``/``redacted`` because a callable is not configuration.
    source_resolver: Any = field(default=None, repr=False, compare=False)
    #: OpenAI **synchronous** wire compatibility opt-in (PRD section 9 Extended).
    #: M1 implements the asynchronous OpenAI-compatible Core surface only; this
    #: flag exists to make the unsupported synchronous mode an explicit refusal
    #: (``400 unsupported_option``) instead of a silent async fallback. Default
    #: ``false``. See ``docs/evidence/m1/wp6.md``.
    openai_sync_enabled: bool = False
    #: Explicit OpenAI synchronous profile: ``async`` | ``refuse`` | ``sync``.
    #: ``sync`` waits for the canonical Job and renders its persisted result;
    #: the legacy boolean is still honoured when this is left at ``async``.
    openai_sync_mode: str = DEFAULT_OPENAI_SYNC_MODE
    #: Maximum seconds the synchronous OpenAI profile waits for a terminal Job.
    openai_sync_wait_seconds: float = DEFAULT_OPENAI_SYNC_WAIT_SECONDS
    #: Maximum seconds the J10 consumer profile waits for a canonical Job to
    #: reach a terminal state before returning a retryable timeout.
    speech_sync_wait_seconds: float = DEFAULT_SPEECH_SYNC_WAIT_SECONDS

    # -- J3 JetStream task transport ---------------------------------------- #
    #: Broker URL. ``None`` (the default) means "no JetStream transport is
    #: configured". It is excluded from ``repr`` and reduced to presence-only by
    #: :meth:`redacted`: a NATS URL may embed ``user:password`` credentials.
    nats_url: str | None = field(default=None, repr=False)
    nats_stream: str = "STT_TASKS"
    nats_consumer: str = "stt-worker"
    nats_subject: str = "stt.tasks.command"
    nats_max_bytes: int = DEFAULT_NATS_MAX_BYTES
    nats_max_msgs: int = DEFAULT_NATS_MAX_MSGS
    nats_max_age_seconds: float = DEFAULT_NATS_MAX_AGE_SECONDS
    nats_duplicate_window_seconds: float = DEFAULT_NATS_DUPLICATE_WINDOW_SECONDS
    nats_max_deliver: int = DEFAULT_NATS_MAX_DELIVER
    nats_ack_wait_seconds: float = DEFAULT_NATS_ACK_WAIT_SECONDS
    nats_nak_delay_seconds: float = DEFAULT_NATS_NAK_DELAY_SECONDS
    nats_publish_timeout_seconds: float = DEFAULT_NATS_PUBLISH_TIMEOUT_SECONDS
    nats_connect_timeout_seconds: float = DEFAULT_NATS_CONNECT_TIMEOUT_SECONDS
    nats_max_reconnect_attempts: int = DEFAULT_NATS_MAX_RECONNECT_ATTEMPTS
    nats_reconnect_time_wait_seconds: float = DEFAULT_NATS_RECONNECT_TIME_WAIT_SECONDS
    nats_command_max_bytes: int = DEFAULT_COMMAND_MAX_BYTES
    nats_outbox_max_pending: int = DEFAULT_OUTBOX_MAX_PENDING
    #: Seconds between two publish passes (J5). See the module default.
    nats_publish_interval_seconds: float = DEFAULT_PUBLISH_INTERVAL_SECONDS
    #: The single switch for the new outbox publisher. Default ``true`` (J5):
    #: the production entrypoint must have a consumer for the ``kind='command'``
    #: rows the public create paths write. ``false`` is the explicit
    #: read-only/rollback posture (accept work, publish nothing) and the
    #: entrypoint then refuses to serve as a production worker. Enabling it while
    #: the legacy dispatcher also runs is refused by
    #: ``stt_hub.server.jetstream.assert_single_active_consumer``.
    nats_publisher_enabled: bool = True

    # -- J4: internal Worker HTTP v1 (mounted; J5 runs the publisher) -------- #
    #: The one Worker identity ``/internal/v1`` accepts (single Worker,
    #: ADR-0002). Client/operator credentials never match it, and the Worker
    #: credential never matches a client.
    worker_id: str = "w1"
    #: Worker secret. ``None`` (the default) makes every ``/internal/*`` request
    #: answer 401: an unconfigured Server exposes no internal surface at all.
    worker_token: str | None = field(default=None, repr=False)
    internal_json_max_bytes: int = DEFAULT_INTERNAL_JSON_MAX_BYTES
    max_inline_result_bytes: int = DEFAULT_MAX_INLINE_RESULT_BYTES
    max_result_artifact_bytes: int = DEFAULT_MAX_RESULT_ARTIFACT_BYTES
    worker_stale_seconds: float = DEFAULT_WORKER_STALE_SECONDS
    source_grant_ttl_seconds: float = DEFAULT_SOURCE_GRANT_TTL_SECONDS
    #: Source-grant signing secret (J5). ``None`` falls back to the Worker token
    #: in :meth:`SourceGrantIssuer.from_settings`; no secret at all = no grant.
    source_grant_secret: str | None = field(default=None, repr=False)

    # -- J7: read-only operator panel ---------------------------------------- #
    #: Operator credential for the read-only panel (PRD section 7). ``None``
    #: (the default) means "this deployment exposes no operator surface": every
    #: ``/operator`` request answers 401. It is a distinct principal from the
    #: client and Worker tokens, and no code path accepts one in place of the
    #: other (C03 scope separation).
    operator_token: str | None = field(default=None, repr=False)
    #: Silence after which a Worker observation is presented as ``offline``
    #: instead of its last reported phase (protocol-v1 section 3.1).
    operator_stale_seconds: float = DEFAULT_WORKER_STALE_SECONDS
    #: Interval between read-only broker observation samples, in seconds. ``0``
    #: disables sampling, and the panel then reports broker metrics as
    #: ``unknown`` rather than inventing zeros.
    operator_broker_sample_seconds: float = DEFAULT_OPERATOR_BROKER_SAMPLE_SECONDS
    #: Response cap for the operator job list (the panel's own bound; the
    #: public list contract is unchanged).
    operator_max_jobs: int = DEFAULT_OPERATOR_MAX_JOBS

    # -- construction ------------------------------------------------------- #

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "Settings":
        """Build settings from ``environ`` (defaults to ``os.environ``).

        Raises :class:`ConfigError` for a missing required variable, an
        illegal value, a non-``true`` ``STT_HUB_SINGLE_PROCESS`` or a
        multi-process/multi-replica environment. No dependency is probed here:
        the caller decides what to do about an unreachable database or storage
        root (``/readyz`` reports it).
        """
        env: Mapping[str, str] = os.environ if environ is None else environ

        for name in MULTI_PROCESS_ENV_VARS:
            raw = env.get(name)
            if raw is None or not isinstance(raw, str) or not raw.strip():
                continue
            try:
                workers = int(raw.strip(), 10)
            except ValueError as exc:
                raise ConfigError(
                    f"{name} must be an integer; multi-process deployment is not supported"
                ) from exc
            if workers > 1:
                raise ConfigError(
                    f"{name}={workers} requests multiple workers; M1 requires a single "
                    "process with one active dispatcher"
                )

        if not _flag(env, ENV_SINGLE_PROCESS, default=False):
            raise ConfigError(
                f"{ENV_SINGLE_PROCESS} must be explicitly 'true'; the facade is not "
                "supported with multiple processes or replicas"
            )

        client_token = _require_secret(env, ENV_CLIENT_TOKEN)
        client_id = _optional(env, ENV_CLIENT_ID) or "default"
        db_path = _require(env, ENV_DB)
        storage_root = _require(env, ENV_STORAGE)
        nyralei_base_url = _require(env, ENV_NYRALEI_BASE_URL)
        nyralei_token = _optional_secret(env, ENV_NYRALEI_TOKEN)
        nyralei_version = _optional(env, ENV_NYRALEI_VERSION)

        allowed_hosts_raw = _optional(env, ENV_ALLOWED_SOURCE_HOSTS)
        allowed_hosts: tuple[str, ...] = ()
        if allowed_hosts_raw:
            allowed_hosts = tuple(
                host.strip().lower()
                for host in allowed_hosts_raw.split(",")
                if host.strip()
            )

        # -- Garage: resolve the *switch* before the credential material ------ #
        # The endpoint decides whether this deployment has a Garage object
        # source at all (docs/m1/runbook.md section 2.3). While it is unset the
        # capability is disabled and **no** Garage credential is read: not the
        # environment value, not a ``_FILE``, not a credential-directory entry.
        # A disabled deployment therefore cannot be broken by Garage material
        # that does not exist, which is what makes the base Compose shape work
        # on a host that has no Garage at all.
        garage_endpoint = _optional(env, ENV_GARAGE_ENDPOINT)
        garage_bucket = _optional(env, ENV_GARAGE_BUCKET)
        garage_selected = bool(garage_endpoint and garage_bucket)

        if not garage_selected:
            # A half-set switch (endpoint without bucket, or the reverse) is
            # treated as "not selected" and stays a *disabled* capability, as
            # ``garage_configured`` has always documented. Only a fully selected
            # deployment is a promise that a working object source exists, and
            # only that promise can be broken by a missing credential.
            garage_access_key: str | None = None
            garage_secret_key: str | None = None
            garage_session_token: str | None = None
        else:
            # The required/optional split is a property of the *deployment*, not
            # of the variable: with the switch on, a document that half-fills
            # the credential set is a broken deployment (fail closed, naming
            # only the missing variable), and the session token is the single
            # optional member - its absence is the ordinary long-lived-key
            # deployment.
            garage_access_key = _require_secret(env, ENV_GARAGE_ACCESS_KEY)
            garage_secret_key = _require_secret(env, ENV_GARAGE_SECRET_KEY)
            garage_session_token = _optional_secret(env, ENV_GARAGE_SESSION_TOKEN)

        # The operator view and the Worker protocol must agree on when a
        # heartbeat becomes stale unless the operator explicitly overrides the
        # presentation threshold.  Parse the Worker value once so a deployment
        # that changes only STT_HUB_WORKER_STALE_SECONDS does not leave the
        # panel silently using the compile-time 60 second default.
        worker_stale_seconds = _positive_float(
            env, ENV_WORKER_STALE_SECONDS, default=DEFAULT_WORKER_STALE_SECONDS
        )

        return cls(
            client_token=client_token,
            client_id=client_id,
            db_path=db_path,
            storage_root=storage_root,
            nyralei_base_url=nyralei_base_url,
            nyralei_token=nyralei_token,
            nyralei_version=nyralei_version,
            nyralei_timeout_seconds=_positive_float(
                env, ENV_NYRALEI_TIMEOUT_SECONDS, default=30.0
            ),
            max_upload_bytes=_positive_int(env, ENV_MAX_UPLOAD_BYTES, default=262_144_000),
            max_url_bytes=_positive_int(env, ENV_MAX_URL_BYTES, default=2_147_483_648),
            dispatch_interval_seconds=_positive_float(
                env, ENV_DISPATCH_INTERVAL_SECONDS, default=1.0
            ),
            uncertainty_ttl_seconds=_positive_float(
                env, ENV_UNCERTAINTY_TTL_SECONDS, default=900.0
            ),
            dispatch_max_attempts=_positive_int(
                env, ENV_DISPATCH_MAX_ATTEMPTS, default=DEFAULT_DISPATCH_MAX_ATTEMPTS
            ),
            reconcile_interval_seconds=_positive_float(
                env,
                ENV_RECONCILE_INTERVAL_SECONDS,
                default=DEFAULT_RECONCILE_INTERVAL_SECONDS,
            ),
            outbox_processing_stale_seconds=_positive_float(
                env,
                ENV_OUTBOX_PROCESSING_STALE_SECONDS,
                default=DEFAULT_OUTBOX_PROCESSING_STALE_SECONDS,
            ),
            input_retention_days=_positive_int(env, ENV_INPUT_RETENTION_DAYS, default=7),
            result_retention_days=_positive_int(env, ENV_RESULT_RETENTION_DAYS, default=30),
            cleanup_interval_seconds=_positive_float(
                env,
                ENV_CLEANUP_INTERVAL_SECONDS,
                default=DEFAULT_CLEANUP_INTERVAL_SECONDS,
            ),
            storage_high_water_bytes=_non_negative_int(
                env, ENV_STORAGE_HIGH_WATER_BYTES, default=0
            ),
            storage_high_water_floor_bytes=_non_negative_int(
                env, ENV_STORAGE_HIGH_WATER_FLOOR_BYTES, default=0
            ),
            allowed_source_hosts=allowed_hosts,
            garage_endpoint=garage_endpoint,
            garage_bucket=garage_bucket,
            garage_mode=_garage_mode(env),
            garage_region=_optional(env, ENV_GARAGE_REGION) or DEFAULT_GARAGE_REGION,
            garage_presign_ttl_seconds=_positive_int(
                env, ENV_GARAGE_PRESIGN_TTL_SECONDS, default=DEFAULT_GARAGE_PRESIGN_TTL_SECONDS
            ),
            garage_path_style=_flag(
                env, ENV_GARAGE_PATH_STYLE, default=DEFAULT_GARAGE_PATH_STYLE
            ),
            # Resolved above from the switch: required when Garage is selected,
            # untouched (and unread) when it is not. See M1-R3-003.
            garage_access_key=garage_access_key,
            garage_secret_key=garage_secret_key,
            garage_session_token=garage_session_token,
            single_process=True,
            default_model=_optional(env, ENV_DEFAULT_MODEL) or DEFAULT_MODEL_NAME,
            source_connect_timeout_seconds=_positive_float(
                env, ENV_SOURCE_CONNECT_TIMEOUT_SECONDS, default=DEFAULT_SOURCE_CONNECT_TIMEOUT_SECONDS
            ),
            source_timeout_seconds=_positive_float(
                env, ENV_SOURCE_TIMEOUT_SECONDS, default=DEFAULT_SOURCE_TIMEOUT_SECONDS
            ),
            openai_sync_enabled=_flag(env, ENV_OPENAI_SYNC_ENABLED, default=False),
            openai_sync_mode=_openai_sync_mode(env),
            openai_sync_wait_seconds=_positive_float(
                env,
                ENV_OPENAI_SYNC_TIMEOUT_SECONDS,
                default=DEFAULT_OPENAI_SYNC_WAIT_SECONDS,
            ),
            speech_sync_wait_seconds=_positive_float(
                env, ENV_SPEECH_SYNC_WAIT_SECONDS, default=DEFAULT_SPEECH_SYNC_WAIT_SECONDS
            ),
            # -- J3/J5 JetStream transport (the production consumer) -------- #
            # No default URL: an unconfigured deployment has no broker, and
            # inventing ``nats://localhost`` would aim traffic at whatever
            # happens to listen there. The publisher switch defaults to true, so
            # a deployment without a URL must either set one or set the switch
            # to false explicitly (the entrypoint refuses the former silently).
            nats_url=_optional(env, ENV_NATS_URL),
            nats_stream=_optional(env, ENV_NATS_STREAM) or "STT_TASKS",
            nats_consumer=_optional(env, ENV_NATS_CONSUMER) or "stt-worker",
            nats_subject=_optional(env, ENV_NATS_SUBJECT) or "stt.tasks.command",
            nats_max_bytes=_positive_int(
                env, ENV_NATS_MAX_BYTES, default=DEFAULT_NATS_MAX_BYTES
            ),
            nats_max_msgs=_positive_int(
                env, ENV_NATS_MAX_MSGS, default=DEFAULT_NATS_MAX_MSGS
            ),
            nats_max_age_seconds=_positive_float(
                env, ENV_NATS_MAX_AGE_SECONDS, default=DEFAULT_NATS_MAX_AGE_SECONDS
            ),
            nats_duplicate_window_seconds=_positive_float(
                env,
                ENV_NATS_DUPLICATE_WINDOW_SECONDS,
                default=DEFAULT_NATS_DUPLICATE_WINDOW_SECONDS,
            ),
            nats_max_deliver=_positive_int(
                env, ENV_NATS_MAX_DELIVER, default=DEFAULT_NATS_MAX_DELIVER
            ),
            nats_ack_wait_seconds=_positive_float(
                env, ENV_NATS_ACK_WAIT_SECONDS, default=DEFAULT_NATS_ACK_WAIT_SECONDS
            ),
            nats_nak_delay_seconds=_positive_float(
                env, ENV_NATS_NAK_DELAY_SECONDS, default=DEFAULT_NATS_NAK_DELAY_SECONDS
            ),
            nats_publish_timeout_seconds=_positive_float(
                env,
                ENV_NATS_PUBLISH_TIMEOUT_SECONDS,
                default=DEFAULT_NATS_PUBLISH_TIMEOUT_SECONDS,
            ),
            nats_connect_timeout_seconds=_positive_float(
                env,
                ENV_NATS_CONNECT_TIMEOUT_SECONDS,
                default=DEFAULT_NATS_CONNECT_TIMEOUT_SECONDS,
            ),
            nats_max_reconnect_attempts=_positive_int(
                env,
                ENV_NATS_MAX_RECONNECT_ATTEMPTS,
                default=DEFAULT_NATS_MAX_RECONNECT_ATTEMPTS,
            ),
            nats_reconnect_time_wait_seconds=_positive_float(
                env,
                ENV_NATS_RECONNECT_TIME_WAIT_SECONDS,
                default=DEFAULT_NATS_RECONNECT_TIME_WAIT_SECONDS,
            ),
            nats_command_max_bytes=_positive_int(
                env, ENV_COMMAND_MAX_BYTES, default=DEFAULT_COMMAND_MAX_BYTES
            ),
            nats_outbox_max_pending=_positive_int(
                env, ENV_OUTBOX_MAX_PENDING, default=DEFAULT_OUTBOX_MAX_PENDING
            ),
            nats_publish_interval_seconds=_positive_float(
                env, ENV_PUBLISH_INTERVAL_SECONDS, default=DEFAULT_PUBLISH_INTERVAL_SECONDS
            ),
            nats_publisher_enabled=_flag(env, ENV_JS_PUBLISHER_ENABLED, default=True),
            # -- J4 internal Worker HTTP v1 (mounted; nothing activated) ---- #
            worker_id=_optional(env, ENV_WORKER_ID) or "w1",
            worker_token=_optional_secret(env, ENV_WORKER_TOKEN),
            internal_json_max_bytes=_positive_int(
                env, ENV_INTERNAL_JSON_MAX_BYTES, default=DEFAULT_INTERNAL_JSON_MAX_BYTES
            ),
            max_inline_result_bytes=_positive_int(
                env, ENV_MAX_INLINE_RESULT_BYTES, default=DEFAULT_MAX_INLINE_RESULT_BYTES
            ),
            max_result_artifact_bytes=_positive_int(
                env,
                ENV_MAX_RESULT_ARTIFACT_BYTES,
                default=DEFAULT_MAX_RESULT_ARTIFACT_BYTES,
            ),
            worker_stale_seconds=worker_stale_seconds,
            source_grant_ttl_seconds=_positive_float(
                env, ENV_SOURCE_GRANT_TTL_SECONDS, default=DEFAULT_SOURCE_GRANT_TTL_SECONDS
            ),
            source_grant_secret=_optional_secret(env, ENV_SOURCE_GRANT_SECRET),
            # -- J7 read-only operator panel (mounted; nothing activated) ---- #
            # The operator credential is optional (a deployment may have no
            # panel), but a *blank* value is a refusal: naming the variable and
            # supplying nothing is a malformed deployment, and silently treating
            # it as "no operator surface" would make a typo look like a policy.
            operator_token=_optional_secret(env, ENV_OPERATOR_TOKEN),
            operator_stale_seconds=_positive_float(
                env, ENV_OPERATOR_STALE_SECONDS, default=worker_stale_seconds
            ),
            operator_broker_sample_seconds=_non_negative_float(
                env,
                ENV_OPERATOR_BROKER_SAMPLE_SECONDS,
                default=DEFAULT_OPERATOR_BROKER_SAMPLE_SECONDS,
            ),
            operator_max_jobs=_positive_int(
                env, ENV_OPERATOR_MAX_JOBS, default=DEFAULT_OPERATOR_MAX_JOBS
            ),
        )

    # -- derived paths ------------------------------------------------------ #

    @property
    def garage_configured(self) -> bool:
        """True only when a Garage object source could actually be served.

        All five pieces are required: an endpoint to sign against, a bucket the
        facade is allowed to read from, and the three credential fields (the
        session token is optional, which is why it is not part of this test).
        "Partially configured" is treated as "not configured" on purpose - a
        deployment that set a bucket but no secret would otherwise fail per
        request with an obscure signing error instead of answering the documented
        ``503 upstream_unavailable``.

        This property reads no file and probes nothing: readiness must be a pure
        configuration statement (PRD section 9).
        """
        return bool(
            self.garage_endpoint
            and self.garage_bucket
            and self.garage_access_key
            and self.garage_secret_key
        )

    @property
    def db_file(self) -> Path:
        return Path(self.db_path)

    @property
    def storage_dir(self) -> Path:
        return Path(self.storage_root)

    def jetstream_config(self) -> Any:
        """Build the J3 transport contract from these settings.

        Imported lazily so :mod:`stt_hub.config` keeps its "standard library
        only, no runtime imports" property: configuration is readable without
        pulling in a broker client, and a deployment that never enables the
        transport never imports one.
        """
        from stt_hub.server.jetstream import JetStreamConfig

        return JetStreamConfig.from_settings(self)

    @property
    def inputs_dir(self) -> Path:
        """Directory holding facade-managed source inputs (WP3 writes here)."""
        return self.storage_dir / "inputs"

    @property
    def results_dir(self) -> Path:
        """Directory holding canonical result artifacts (WP6 writes here)."""
        return self.storage_dir / "results"

    @property
    def tmp_dir(self) -> Path:
        """Directory holding in-progress uploads (``source_adapters`` writes here)."""
        return self.storage_dir / "tmp"

    # -- redaction ---------------------------------------------------------- #

    def redacted(self) -> dict[str, Any]:
        """Configuration summary safe for logs, ``/metrics`` or evidence.

        Secret values are replaced by a short fingerprint; presence is reported
        as a boolean so an operator can still see *whether* a secret is
        configured. No path is included: paths are not needed to diagnose a
        configuration problem and are treated as sensitive (A15).
        """
        summary: dict[str, Any] = {}
        for item in fields(self):
            name = item.name
            if name in SECRET_FIELDS:
                value = getattr(self, name)
                summary[name] = (
                    None if value is None else f"sha256:{_secret_fingerprint(value)}"
                )
            elif name in ("db_path", "storage_root"):
                summary[name] = "configured" if getattr(self, name) else None
            elif name == "nats_url":
                # Presence only. A NATS URL may carry ``user:password`` and always
                # names an internal host, so neither the value nor the host is
                # echoed - not even into ``/metrics`` or a start-up log line.
                summary[name] = "configured" if getattr(self, name) else None
            elif name == "source_resolver":
                # A callable is not configuration an operator reads; report only
                # whether the production resolver is in use (A15: no repr of a
                # test object can leak into a log or ``/metrics``).
                summary[name] = "default" if getattr(self, name) is None else "injected"
            else:
                summary[name] = getattr(self, name)
        return summary

    def __repr__(self) -> str:  # pragma: no cover - exercised through tests
        return f"Settings({self.redacted()!r})"


def load_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """Alias kept for call sites that read like a loader (see ``from_env``)."""
    return Settings.from_env(environ)
