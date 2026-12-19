"""Provider-neutral backend interface and the deterministic synthetic backend.

The interface is what a real GPU backend (WhisperX/pyannote, J6) and the local
no-GPU backend both implement:

* :meth:`Backend.transcribe` receives a :class:`BackendRequest` and returns a
  **canonical result document** - ``text``/``language``/``segments`` plus
  ``alignment_precision``/``backend``/``model``/``schema_version`` - which the
  Server validates against the frozen canonical v2 schema before it accepts it.
* :attr:`Backend.capabilities` are the capabilities the backend *actually* has.
  They are reported to the Server at begin and used for negotiation; claiming a
  capability the backend cannot honour is a lie the protocol has no way to
  correct, so :class:`SyntheticBackend` derives its claims from what it emits.

The synthetic backend exists so the whole Worker path runs with **no GPU**: it
is deterministic (same request -> byte-identical result), it invents no timing
(``start``/``end`` stay unknown, ``alignment_precision`` is ``none``) and it
never claims model quality. Its ``backend`` field is ``"synthetic"``, so a
result produced here is honestly attributed in the canonical provenance; a
structural PASS on this backend is not a claim about WhisperX, a GPU or CER/DER.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Protocol, runtime_checkable

from stt_hub import contracts as c

__all__ = [
    "BackendError",
    "BackendCancelled",
    "BackendRequest",
    "BackendCapabilities",
    "Backend",
    "SyntheticBackend",
    "new_synthetic_backend",
    "SYNTHETIC_BACKEND_NAME",
    "SYNTHETIC_MODEL_NAME",
]

SYNTHETIC_BACKEND_NAME = "synthetic"
SYNTHETIC_MODEL_NAME = "stt-hub-synthetic-v1"


class BackendError(RuntimeError):
    """A backend failure, classified for the protocol's failure path.

    ``error_class`` is the token the Worker reports to the Server through
    ``fail`` (protocol-v1 section 9); ``retryable`` is the *local* classification
    the harness uses to decide between NAK+delay and a durable permanent failure.
    The message is a safe summary: it must not carry a path, a URL, a token or
    transcript text.
    """

    def __init__(self, error_class: str, message: str, *, retryable: bool = False) -> None:
        self.error_class = str(error_class)
        self.retryable = bool(retryable)
        super().__init__(f"{self.error_class}: {message}")


class BackendCancelled(BackendError):
    """The pipeline observed the cancel flag (a stall or a shutdown)."""

    def __init__(self, message: str = "pipeline cancelled") -> None:
        super().__init__("pipeline_stalled", message, retryable=True)


@dataclass(frozen=True)
class BackendRequest:
    """One unit of work, derived entirely from the authorized attempt.

    ``source`` is the short-lived authorization document the Server issued; a
    backend that needs the media consults it through the Worker's fetch seam.
    ``required_capabilities`` are the capabilities the Job asked for - the
    backend may use them to decide granularity, but it must never silently drop
    one (the Server has already refused the Job if it could not be honoured).

    ``min_speakers``/``max_speakers`` are the Job's own numeric speaker bounds,
    carried on the internal ``begin`` response's additive ``options`` object
    (see ``docs/program/protocol-v1.md`` section 3 and the B10-R1-01 decision
    record). ``None`` means "the Job named no bound", which is a distinct fact
    from "use the Worker's configured default": a backend resolves ``None``
    against its own configuration, and a backend with no default passes
    ``None`` straight through to the diarizer (pyannote then chooses freely).
    """

    job_id: str
    command_id: str
    attempt_id: str
    model: str
    language: str | None
    source: Mapping[str, Any] | None
    #: The media bytes the Worker fetched through the short-lived source
    #: authorization, when the caller supplied a fetcher (J5). ``None`` means the
    #: backend did not ask for the media (``requires_source`` is false) or the
    #: fetch was not routed through this Worker; a backend that needs the bytes
    #: must treat ``None`` as "no media", never as an empty file.
    media: bytes | None = None
    required_capabilities: tuple[str, ...] = ()
    diarize: bool = False
    word_timestamps: bool = False
    #: Per-request speaker bounds, when the Job named them. The request wins; the
    #: backend's environment is only the fallback (B10-R1-01).
    min_speakers: int | None = None
    max_speakers: int | None = None


@dataclass(frozen=True)
class BackendCapabilities:
    """What a backend can really do (protocol-v1 section 11).

    ``word_timestamps`` is ``False`` for any backend that does not produce real
    timing - the synthetic one included: canonical result v1 has no word array,
    and expressing word alignment without timing would be fabrication.
    """

    word_timestamps: bool
    diarization: bool
    models: tuple[str, ...]

    def as_mapping(self) -> dict[str, Any]:
        """The wire shape the internal ``status``/``begin`` bodies use."""
        return {
            "word_timestamps": bool(self.word_timestamps),
            "diarization": bool(self.diarization),
            "models": list(self.models),
        }

    def supported_names(self) -> tuple[str, ...]:
        names = []
        if self.word_timestamps:
            names.append("word_timestamps")
        if self.diarization:
            names.append("diarization")
        return tuple(names)


@runtime_checkable
class Backend(Protocol):
    """The provider-neutral execution seam."""

    name: str

    @property
    def capabilities(self) -> BackendCapabilities: ...

    @property
    def requires_source(self) -> bool: ...

    def transcribe(
        self,
        request: BackendRequest,
        *,
        cancel: Callable[[], bool],
        progress: Callable[[float], None],
    ) -> Mapping[str, Any]: ...


class SyntheticBackend:
    """Deterministic, no-GPU backend for local acceptance runs.

    Same request -> same canonical document, byte for byte: the text is derived
    from a digest of the request's stable inputs (source identity, model,
    language, diarization), so a redelivery of the same Job produces the same
    bytes and a re-execution is comparable rather than random.

    Honesty constraints, enforced by what it emits rather than by a comment:

    * **no timing**: ``start``/``end`` are ``None`` (unknown) and
      ``alignment_precision`` is ``"none"``; it never fabricates a timestamp;
    * **no quality claim**: ``backend`` is ``"synthetic"`` and the model name is
      ``stt-hub-synthetic-v1``, so provenance cannot be mistaken for WhisperX;
    * **capabilities are real**: it advertises ``diarization`` only when it can
      actually fill ``speaker`` (which it does deterministically), and never
      advertises ``word_timestamps``.
    """

    name = SYNTHETIC_BACKEND_NAME

    def __init__(
        self,
        *,
        diarization: bool = True,
        model: str = SYNTHETIC_MODEL_NAME,
        segments: int = 2,
        step_delay_seconds: float = 0.0,
    ) -> None:
        if segments < 1:
            raise ValueError("segments must be >= 1")
        self._diarization = bool(diarization)
        self._model = str(model)
        self._segments = int(segments)
        self._step_delay_seconds = float(step_delay_seconds)

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            word_timestamps=False,
            diarization=self._diarization,
            models=(self._model,),
        )

    @property
    def requires_source(self) -> bool:
        """The synthetic transcript is keyed on the source identity, so yes."""
        return True

    def terminate(self) -> None:  # pragma: no cover - nothing external to stop
        """Best-effort local termination hook (no child process to kill)."""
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
                    "diarize": bool(request.diarize and self._diarization),
                    "segment": index,
                }
            ).encode("utf-8")
        ).hexdigest()

    def transcribe(
        self,
        request: BackendRequest,
        *,
        cancel: Callable[[], bool],
        progress: Callable[[float], None],
    ) -> Mapping[str, Any]:
        texts: list[str] = []
        segments: list[dict[str, Any]] = []
        for index in range(self._segments):
            if cancel():
                raise BackendCancelled()
            if self._step_delay_seconds:
                # A deterministic, cancellable delay: it makes progress and the
                # stall budget observable without ever fabricating timing in the
                # *result*.
                waited = 0.0
                while waited < self._step_delay_seconds:
                    if cancel():
                        raise BackendCancelled()
                    time.sleep(min(0.05, self._step_delay_seconds - waited))
                    waited += 0.05
            digest = self._digest(request, index)
            text = f"synthetic segment {index + 1} {digest[:8]}"
            texts.append(text)
            segments.append(
                {
                    "text": text,
                    # Unknown timing stays unknown: never 0, never invented.
                    "start": None,
                    "end": None,
                    "speaker": f"SYNTHETIC_SPEAKER_{index % 2:02d}" if self._diarization else None,
                    "words": [],
                }
            )
            progress(min(1.0, (index + 1) / self._segments))
        language = request.language if isinstance(request.language, str) and request.language else "und"
        document = {
            "text": " ".join(texts),
            "language": language,
            "segments": segments,
            "alignment_precision": "none",
            "backend": SYNTHETIC_BACKEND_NAME,
            "model": request.model or self._model,
            "schema_version": c.SCHEMA_VERSION,
        }
        # Fail loudly here rather than at the Server: a backend that cannot
        # produce the canonical shape is a local bug, not a Job failure.
        c.validate_canonical_result(document)
        return document


def new_synthetic_backend(*, diarization: bool = True, model: str = SYNTHETIC_MODEL_NAME) -> SyntheticBackend:
    """Convenience constructor used by the Worker entrypoint."""
    return SyntheticBackend(diarization=diarization, model=model)
