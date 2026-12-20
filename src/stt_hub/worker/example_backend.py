"""ASR-only backend example for contributors (WI-20261219-006).

This module is a *template*, not a production backend. It shows the minimal
honest shape of a Path-A contribution: an ASR-only adapter that produces text
and segments and leaves word alignment and speaker separation to the optional
shared reference stages in :mod:`stt_hub.worker.reference_stages` — instead
of every backend reimplementing the same post-processing.

What it demonstrates, in the order a contributor meets it:

1. Reading :class:`~stt_hub.worker.backends.BackendRequest` (source identity,
   model, language, required capabilities);
2. Declaring :class:`~stt_hub.worker.backends.BackendCapabilities` that are
   *true*: this example has no timing and no diarization, and says exactly
   that — the Server refuses Jobs against this declaration, so an inflated
   claim here would break real Jobs;
3. Returning a document that passes
   :func:`stt_hub.contracts.validate_canonical_result` (canonical v2,
   ``schema_version`` ``"2"``);
4. Being called by the Worker harness through the same ``Backend`` seam as
   the real WhisperX backend (see ``tests/worker/test_example_backends.py``
   for a harness-level run).

Honesty rules it enforces by construction — copy these into your own adapter:

* never fabricate timing: unknown stays ``None`` with precision ``"none"``,
  never ``0`` and never an invented value;
* never fabricate speaker labels;
* never silently drop a required capability it cannot honour: it fails with a
  typed :class:`~stt_hub.worker.backends.BackendError` instead;
* determinism: the same request produces byte-identical output, so a
  redelivery is comparable rather than random. The real adapters earn this
  with their models; this example earns it with a digest.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Mapping
from typing import Any

from stt_hub import contracts as c
from stt_hub.worker.backends import (
    BackendCapabilities,
    BackendCancelled,
    BackendError,
    BackendRequest,
)

EXAMPLE_BACKEND_NAME = "asr-only-example"
EXAMPLE_MODEL_NAME = "asr-only-example-v1"

__all__ = [
    "EXAMPLE_BACKEND_NAME",
    "EXAMPLE_MODEL_NAME",
    "AsrOnlyExampleBackend",
    "new_example_backend",
]


class AsrOnlyExampleBackend:
    """Deterministic, no-GPU ASR-only adapter template (Path A).

    Satisfies :class:`~stt_hub.worker.backends.Backend` and therefore runs
    through the Worker harness unchanged. It produces two segments by default
    whose text is a digest of the request's stable inputs; timing and speaker
    are always unknown, which is the honest default for an adapter that has
    no aligner or diarizer behind it.
    """

    name = EXAMPLE_BACKEND_NAME

    def __init__(self, *, segments: int = 2, model: str = EXAMPLE_MODEL_NAME) -> None:
        if segments < 1:
            raise ValueError("segments must be >= 1")
        self._segments = int(segments)
        self._model = str(model)

    @property
    def capabilities(self) -> BackendCapabilities:
        # True capabilities only. word_timestamps=False and diarization=False
        # are facts about this backend, not conservatism: it emits no timing
        # and no speaker labels, ever.
        return BackendCapabilities(
            word_timestamps=False,
            diarization=False,
            models=(self._model,),
        )

    @property
    def requires_source(self) -> bool:
        # The example keys its transcript on the source identity, so the
        # Worker fetches media through the short-lived grant seam like any
        # source-backed adapter. An adapter that generates without source
        # bytes (e.g. text-to-speech side products) may return False here.
        return True

    def terminate(self) -> None:
        """Best-effort local termination hook (nothing external to stop)."""
        return None

    # -- execution ---------------------------------------------------------- #

    def _digest(self, request: BackendRequest, index: int) -> str:
        identity: Any = None
        if request.source is not None:
            identity = request.source.get("identity")
        return hashlib.sha256(
            c.canonical_json(
                {
                    "identity": identity,
                    "model": request.model or self._model,
                    "language": request.language,
                    "segment": index,
                }
            ).encode("utf-8")
        ).hexdigest()

    def _refuse_unsupported_capabilities(self, request: BackendRequest) -> None:
        # The Server has already refused Jobs it could not honour. A request
        # that still names a capability this backend lacks is a local
        # contract violation: fail loudly and typed, never drop it silently
        # and never pretend the Job succeeded with a thinner result.
        unsupported = sorted(
            name
            for name in request.required_capabilities
            if name not in self.capabilities.supported_names()
        )
        if unsupported:
            raise BackendError(
                "invalid_input",
                "request requires capabilities this backend does not provide: "
                + ", ".join(unsupported),
                retryable=False,
            )

    def transcribe(
        self,
        request: BackendRequest,
        *,
        cancel: Callable[[], bool],
        progress: Callable[[float], None],
    ) -> Mapping[str, Any]:
        self._refuse_unsupported_capabilities(request)
        texts: list[str] = []
        segments: list[dict[str, Any]] = []
        for index in range(self._segments):
            if cancel():
                raise BackendCancelled()
            digest = self._digest(request, index)
            text = f"example asr segment {index + 1} {digest[:8]}"
            texts.append(text)
            segments.append(
                {
                    "text": text,
                    # Unknown timing stays unknown: never 0, never invented.
                    "start": None,
                    "end": None,
                    "speaker": None,
                    "words": [],
                }
            )
            progress(min(1.0, (index + 1) / self._segments))
        language = request.language if isinstance(request.language, str) and request.language else "und"
        document = {
            "text": " ".join(texts),
            "language": language,
            "segments": segments,
            # Derived from what was emitted, never declared aspirationally.
            "alignment_precision": "none",
            "backend": EXAMPLE_BACKEND_NAME,
            "model": request.model or self._model,
            "schema_version": c.SCHEMA_VERSION,
        }
        # Fail loudly here rather than at the Server: a backend that cannot
        # produce the canonical shape is a local bug, not a Job failure.
        c.validate_canonical_result(document)
        return document


def new_example_backend(*, segments: int = 2, model: str = EXAMPLE_MODEL_NAME) -> AsrOnlyExampleBackend:
    """Convenience constructor mirroring ``new_synthetic_backend``."""
    return AsrOnlyExampleBackend(segments=segments, model=model)
