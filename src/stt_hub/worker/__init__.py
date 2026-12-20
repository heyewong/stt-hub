"""Single Worker harness package (J4).

``stt_hub.worker`` is the 4070-side counterpart of ``stt_hub.server.internal_api``:
configuration/identity, a provider-neutral backend interface with a deterministic
synthetic implementation, an internal-HTTP client and the execution loop that
ties them to the JetStream transport.

It deliberately contains **no** database access, no Garage administration
credential and no scheduler: the Worker asks the Server for authorization
(``begin``), asks again for a short-lived source grant when it needs one,
executes exactly one delivery at a time and reports the result back. Everything
canonical stays on the Server (ADR-0002).
"""

from __future__ import annotations

from stt_hub.worker.backends import (
    Backend,
    BackendCapabilities,
    BackendCancelled,
    BackendError,
    BackendRequest,
    SyntheticBackend,
    new_synthetic_backend,
)
from stt_hub.worker.example_backend import (
    AsrOnlyExampleBackend,
    EXAMPLE_BACKEND_NAME,
    EXAMPLE_MODEL_NAME,
    new_example_backend,
)
from stt_hub.worker.reference_stages import (
    align_reference,
    diarize_reference,
    fuse_asr_only,
    optional_dependency,
)
from stt_hub.worker.client import (
    HttpInternalClient,
    InternalClient,
    InternalResponse,
    InternalTransportError,
)
from stt_hub.worker.config import WorkerConfig, WorkerConfigError, new_incarnation
from stt_hub.worker.harness import (
    PERMANENT_ERROR_CLASSES,
    TRANSIENT_ERROR_CLASSES,
    WorkerHarness,
    WorkerOutcome,
    classify_failure,
)
from stt_hub.worker.lifecycle import LifecycleResult, LifecycleSnapshot, WorkerLifecycle
from stt_hub.worker.agent import AgentEndpoint, LocalControlClient, WorkerAgent

__all__ = [
    "Backend",
    "BackendCapabilities",
    "BackendCancelled",
    "BackendError",
    "BackendRequest",
    "SyntheticBackend",
    "new_synthetic_backend",
    "AsrOnlyExampleBackend",
    "EXAMPLE_BACKEND_NAME",
    "EXAMPLE_MODEL_NAME",
    "new_example_backend",
    "align_reference",
    "diarize_reference",
    "fuse_asr_only",
    "optional_dependency",
    "HttpInternalClient",
    "InternalClient",
    "InternalResponse",
    "InternalTransportError",
    "WorkerConfig",
    "WorkerConfigError",
    "new_incarnation",
    "PERMANENT_ERROR_CLASSES",
    "TRANSIENT_ERROR_CLASSES",
    "WorkerHarness",
    "WorkerOutcome",
    "classify_failure",
    "LifecycleResult",
    "LifecycleSnapshot",
    "WorkerLifecycle",
    "AgentEndpoint",
    "LocalControlClient",
    "WorkerAgent",
]
