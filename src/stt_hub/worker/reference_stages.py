"""Optional shared reference stages for post-ASR processing (WI-20261219-006).

Path-A contributors write an ASR-only adapter and reuse shared alignment /
speaker-separation work instead of every backend rewriting it. These stages
are *reference seams*, not a pipeline:

* **pure functions** — no network jobs, no stage DAG, and the Server never
  learns about them: they run inside the Worker, within one adapter call;
* **optional dependencies** — the stages never import torch / pyannote /
  wav2vec2 themselves. Callers pass callables wired to whatever the Worker
  actually has (:func:`optional_dependency` probes availability); without
  them the stages degrade honestly rather than fabricate;
* **honest by construction** — ``alignment_precision`` and speaker labels
  are *derived from what the stages actually produced*, never declared: an
  absent aligner yields precision ``"none"`` (or ``"segment"`` when the ASR
  adapter emitted segment timing), an absent diarizer leaves ``speaker``
  null. The frozen canonical validator is the last line of defence:
  malformed stage output fails there, loudly.

A full-pipeline backend (Path B) does not need these at all — it implements
the ``Backend`` Protocol and returns canonical results directly.
"""

from __future__ import annotations

import importlib.util
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from stt_hub import contracts as c

__all__ = [
    "optional_dependency",
    "diarize_reference",
    "align_reference",
    "fuse_asr_only",
    "canonicalize",
]

SpeakerCallable = Callable[[list[dict[str, Any]]], list[dict[str, Any]]]
AlignerCallable = Callable[[list[dict[str, Any]]], list[dict[str, Any]]]


def optional_dependency(module: str) -> bool:
    """True when a heavy optional dependency is importable on this Worker.

    Typical arguments: ``"torch"``, ``"pyannote.audio"``, ``"wav2vec2"``.
    The stages themselves never import these; this probe exists so a Worker
    can decide at boot whether to wire a real aligner/diarizer behind the
    reference seams, and degrade honestly when it cannot.
    """
    try:
        return importlib.util.find_spec(module) is not None
    except ModuleNotFoundError:
        return False


def _precision_of(segments: Sequence[Mapping[str, Any]]) -> str:
    """Derive alignment precision from segment content — never declare it."""
    for segment in segments:
        for word in segment.get("words") or []:
            if word.get("start") is not None and word.get("end") is not None:
                return "word"
    for segment in segments:
        if segment.get("start") is not None and segment.get("end") is not None:
            return "segment"
    return "none"


def diarize_reference(
    segments: list[dict[str, Any]],
    diarizer: SpeakerCallable | None = None,
) -> list[dict[str, Any]]:
    """Assign speaker labels through an optional diarizer seam.

    Without a diarizer the segments pass through unchanged: ``speaker`` stays
    ``null`` and no label is invented. With one, the caller-provided callable
    receives the segments and returns them with ``speaker`` filled (its own
    contract); malformed output is rejected by the canonical validator at the
    fuse boundary, not patched up here.
    """
    if diarizer is None:
        return segments
    return diarizer(segments)


def align_reference(
    segments: list[dict[str, Any]],
    aligner: AlignerCallable | None = None,
) -> list[dict[str, Any]]:
    """Attach word-level timing through an optional aligner seam.

    Without an aligner the segments pass through unchanged. The precision of
    the fused document is then derived from what actually exists — an absent
    aligner never upgrades ``alignment_precision`` to ``"word"``.
    """
    if aligner is None:
        return segments
    return aligner(segments)


def fuse_asr_only(
    asr_document: Mapping[str, Any],
    *,
    aligner: AlignerCallable | None = None,
    diarizer: SpeakerCallable | None = None,
) -> dict[str, Any]:
    """Assemble an ASR-only result into a canonical v2 document.

    Runs the optional shared stages when the Worker has them, degrades
    honestly when it does not, and validates through the frozen canonical
    validator before returning. The caller's ASR text, language, backend and
    model provenance are preserved exactly — stages may only add what they
    can really produce.
    """
    segments = [dict(segment) for segment in asr_document["segments"]]
    segments = diarize_reference(segments, diarizer)
    segments = align_reference(segments, aligner)
    document = {
        "text": asr_document["text"],
        "language": asr_document["language"],
        "segments": segments,
        # Derived from emitted content, never declared aspirationally.
        "alignment_precision": _precision_of(segments),
        "backend": asr_document["backend"],
        "model": asr_document["model"],
        "schema_version": asr_document["schema_version"],
    }
    return c.validate_canonical_result(document)


def canonicalize(document: Mapping[str, Any]) -> dict[str, Any]:
    """Run the frozen canonical v2 validator (the gate for every backend)."""
    return c.validate_canonical_result(document)
