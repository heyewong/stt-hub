"""Canonical result normalization and artifact persistence (WP6, PRD 3/4.3).

This module is the only place that turns a Nyralei result document into the
facade's canonical result and the durable artifacts behind
``GET /v1/transcriptions/{job_id}/result`` and
``GET /v1/transcriptions/{job_id}/artifact/{json|txt|srt}``.

The upstream document is **nested**: ``language``/``text`` at the top level and a
``segments`` **object** holding the ``segments`` array and the ``word_segments``
array (WP0 evidence, result row). Everything below is written against that
shape, and a document that does not have it is refused rather than read
optimistically: reading zero segments out of the wrong shape publishes an empty
transcript, which is worse than not completing the job.

The six rules that matter, each with its reason:

1. **Never fabricate timing.** A segment's ``start``/``end`` is copied only when
   the upstream really supplied a finite number. A missing key stays missing and
   a non-numeric one is dropped - never ``0``, never a guess. Subtitle output
   built on invented timestamps is silently wrong, and the WP0 contract
   (``contracts.validate_canonical_result``) was written to make that mistake
   impossible to commit by accident.
2. **``alignment_precision`` describes what the upstream actually produced**,
   from the frozen domain ``none|segment|word``. ``char`` belongs to M2's
   ``return_char_alignments`` work and can never appear here.
3. **Speaker passes through unchanged**, including ``null``. ``SPEAKER_00`` is
   the upstream's own label and is not renumbered, prefixed or interpreted: the
   facade is a translator, not a diarization authority.
4. **A structurally invalid document is a bad result, not a completed job.**
   Every refusal raises :class:`ResultNormalizationError`, which
   :class:`ResultNormalizer.__call__` catches and reports as ``False`` so WP5's
   reconciler reschedules instead of marking the job ``completed``. That bridges
   exactly to the WP5 bad-result test: the reconciler refuses to complete a job
   whose recorder fails, and this is the recorder.
5. **Artifacts are written atomically and idempotently.** Bytes go to a
   temporary file, are ``fsync``-ed, and are moved into place with
   ``os.replace``; a second normalization of the same job rewrites the same
   files with the same content, so the recorded hash never changes and no second
   copy appears.
6. **The upstream document is kept verbatim beside the canonical result**
   (``upstream.json``) as provenance. It is deliberately **not** exposed by any
   API - the public surface serves only the canonical document and the TXT/SRT
   artifacts - and it is never deleted by the facade, because it is the only
   evidence of what the execution plane actually returned if a normalization
   question is ever reopened. See the module constant
   :data:`UPSTREAM_FILENAME`.

Storage layout, all relative paths inside the storage root::

    results/<job_id>/result.json      canonical result (also the ``json`` artifact)
    results/<job_id>/result.txt       plain text
    results/<job_id>/result.srt       optional; only when timing exists
    results/<job_id>/upstream.json    raw upstream envelope (provenance, not served)

Only file I/O and pure computation happen here: no network, no store call, no
lock. The caller (the reconciler, through the recorder seam) owns persistence of
the locator and the hash.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

from stt_hub.contracts import (
    ALIGNMENT_PRECISIONS,
    SCHEMA_VERSION,
    validate_canonical_result,
)

__all__ = [
    "ResultNormalizationError",
    "NormalizedResult",
    "NormalizerResult",
    "ResultNormalizer",
    "Alignment",
    "ALIGNMENT_NONE",
    "ALIGNMENT_SEGMENT",
    "ALIGNMENT_WORD",
    "BACKEND_NAME",
    "RESULTS_DIRNAME",
    "RESULT_JSON_FILENAME",
    "RESULT_TXT_FILENAME",
    "RESULT_SRT_FILENAME",
    "UPSTREAM_FILENAME",
    "canonical_result_from_envelope",
    "render_txt",
    "render_srt",
]


class ResultNormalizationError(Exception):
    """A document that is not the pinned upstream result shape.

    Raised instead of quietly producing an empty transcript. The message names
    the rule that failed and never carries transcript text, a path or a URL
    (A15); the recorder converts it into a ``False`` verdict so the reconciler
    keeps the job in flight rather than completing it with nothing stored.
    """


# --------------------------------------------------------------------------- #
# Frozen constants
# --------------------------------------------------------------------------- #

#: ``backend`` value of every canonical result. The execution plane is Nyralei;
#: a value invented here would make the public document lie about where the work
#: was done.
BACKEND_NAME = "nyralei"

#: Storage subdirectory for results, matching ``Settings.results_dir``.
RESULTS_DIRNAME = "results"

RESULT_JSON_FILENAME = "result.json"
RESULT_TXT_FILENAME = "result.txt"
RESULT_SRT_FILENAME = "result.srt"

#: Verbatim upstream envelope kept for provenance. Never served by a route and
#: never removed: the canonical document is a *translation*, so the original is
#: the only thing that can settle a question about what was translated.
UPSTREAM_FILENAME = "upstream.json"

#: Alignment precisions this module can produce. ``char`` is absent by design
#: (M2); the set is asserted against the contract's domain below so the two can
#: never drift.
ALIGNMENT_NONE = "none"
ALIGNMENT_SEGMENT = "segment"
ALIGNMENT_WORD = "word"

Alignment = str

assert {ALIGNMENT_NONE, ALIGNMENT_SEGMENT, ALIGNMENT_WORD} <= ALIGNMENT_PRECISIONS  # noqa: S101

#: Maximum SRT timestamp this renderer will emit. The SubRip format is
#: ``HH:MM:SS,mmm``; anything beyond the format's own range is a corrupt
#: timestamp, and silently wrapping it would produce a subtitle file that plays
#: at the wrong time. 99:59:59.999 is the largest representable value.
MAX_SRT_SECONDS = 99 * 3600 + 59 * 60 + 59.999

#: Upper bound on a single segment/word text field. Upstream text is bounded in
#: practice; an absurd one is a corrupt document, not a transcript.
MAX_TEXT_CHARS = 1_000_000


# --------------------------------------------------------------------------- #
# Result of one normalization
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class NormalizedResult:
    """Everything the store needs to publish one canonical result."""

    #: Canonical document (already validated by ``validate_canonical_result``).
    document: dict[str, Any]
    #: Locator keys the HTTP layer resolves, all relative to the storage root.
    artifacts: dict[str, str]
    #: sha256 of the canonical JSON bytes - the ``jobs.result_sha256`` value.
    sha256: str
    #: sha256 of the verbatim upstream envelope (provenance, never served).
    upstream_sha256: str
    alignment_precision: str
    #: Number of segments rendered into the SRT artifact (0 when none).
    timed_segments: int
    #: Number of segments whose timing was incomplete and therefore skipped.
    untimed_segments: int
    srt_generated: bool

    @property
    def locator(self) -> dict[str, Any]:
        """The ``result_locator_json`` document for this result.

        Only artifacts that really exist appear: a job with no usable timing
        has no ``srt`` key at all, so the artifact route can answer an honest
        404 instead of reading a missing file or inventing content.
        """
        return {"artifacts": dict(self.artifacts)}

    def locator_json(self) -> str:
        """Deterministic JSON for the ``jobs.result_locator_json`` column."""
        return json.dumps(self.locator, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


#: The recorder verdict: ``True`` means "durably stored, the job may complete".
NormalizerResult = bool


# --------------------------------------------------------------------------- #
# Envelope -> canonical result
# --------------------------------------------------------------------------- #


def _finite_number(value: Any) -> float | None:
    """Return ``value`` as a finite float, or ``None`` when it is not one.

    ``bool`` is excluded deliberately: ``True`` is an ``int`` in Python and a
    timing of ``true`` is a corrupt document, not one second. Non-finite values
    (``NaN``/``inf``) are refused for the same reason the contract refuses them.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    if not math.isfinite(number):
        return None
    return number


def _segment_text(value: Any) -> str | None:
    """Upstream segment text, or ``None`` when it is not a usable string.

    A missing or non-string ``text`` is *not* defaulted to ``""``: an empty
    subtitle line is content the upstream never produced, and the contract
    requires ``text`` to be a string on every canonical segment.
    """
    if not isinstance(value, str):
        return None
    if len(value) > MAX_TEXT_CHARS:
        return None
    return value


def _speaker_of(source: Mapping[str, Any]) -> str | None:
    """Speaker label, passed through unchanged.

    ``None`` and an absent key both mean "no speaker" for this segment; a
    non-string speaker (a number, an object) is also reported as ``None``
    because the canonical contract allows only a string or ``null`` and the
    facade has no basis to stringify an upstream value it does not understand.
    ``SPEAKER_00`` and friends are returned exactly as received.
    """
    value = source.get("speaker")
    if isinstance(value, str):
        return value
    return None


def _nested_arrays(envelope: Mapping[str, Any]) -> tuple[list[Any], list[Any]]:
    """Read ``segments.segments`` / ``segments.word_segments`` from the envelope.

    The pinned upstream nests both arrays under a ``segments`` **object**. An
    array in that position is the OpenAI shape, i.e. a different producer
    entirely, and reading it as "zero segments" would publish an empty
    transcript - precisely the failure WP0's negative fixture exists to catch.
    """
    nested = envelope.get("segments")
    if not isinstance(nested, Mapping):
        raise ResultNormalizationError(
            "upstream result segments is not the pinned nested object"
        )
    segments = nested.get("segments")
    if not isinstance(segments, list):
        raise ResultNormalizationError("upstream result segments.segments is not an array")
    word_segments = nested.get("word_segments")
    if word_segments is None:
        # Absent is tolerated as "no word timings"; a present non-array is not.
        word_segments = []
    if not isinstance(word_segments, list):
        raise ResultNormalizationError(
            "upstream result segments.word_segments is not an array"
        )
    return segments, word_segments


def _canonical_words(raw_words: Any) -> list[dict[str, Any]]:
    """Translate upstream word objects onto the canonical v2 word shape."""
    if not isinstance(raw_words, list):
        return []
    words: list[dict[str, Any]] = []
    for raw in raw_words:
        if not isinstance(raw, Mapping):
            continue
        text = raw.get("word")
        if not isinstance(text, str):
            text = raw.get("text")
        if not isinstance(text, str) or not text:
            continue
        word: dict[str, Any] = {"text": text}
        for key in ("start", "end"):
            number = _finite_number(raw.get(key))
            if number is not None:
                word[key] = number
        if "start" not in word or "end" not in word:
            # Word-level alignment needs both endpoints; incomplete words are
            # not published as v2 word timing and are never padded with 0.
            continue
        speaker = _speaker_of(raw)
        if speaker is not None:
            word["speaker"] = speaker
        words.append(word)
    return words


def _segment_words(raw: Mapping[str, Any], flat_words: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Use the segment's own words, else the flat upstream words in its span."""
    if "words" in raw:
        return _canonical_words(raw.get("words"))
    start = _finite_number(raw.get("start"))
    end = _finite_number(raw.get("end"))
    if start is None or end is None:
        return []
    return [
        word
        for word in flat_words
        if _finite_number(word.get("start")) is not None
        and start <= _finite_number(word.get("start")) <= end
    ]


def _canonical_segments(
    segments: list[Any], flat_words: list[Any]
) -> list[dict[str, Any]]:
    """Translate the upstream segment array, preserving timing and words."""
    canonical: list[dict[str, Any]] = []
    canonical_flat_words = _canonical_words(flat_words)
    for index, raw in enumerate(segments):
        if not isinstance(raw, Mapping):
            raise ResultNormalizationError(f"upstream segment {index} is not an object")
        text = _segment_text(raw.get("text"))
        if text is None:
            raise ResultNormalizationError(
                f"upstream segment {index} has no usable text"
            )
        segment: dict[str, Any] = {"text": text}
        # Timing is copied only when the upstream really gave a finite number.
        # A missing key stays missing; a string like "1.0" is dropped rather
        # than parsed, because coercing it would be fabricating a value the
        # upstream did not state in the domain the contract defines.
        for key in ("start", "end"):
            number = _finite_number(raw.get(key))
            if number is not None:
                segment[key] = number
        segment["speaker"] = _speaker_of(raw)
        words = _segment_words(raw, canonical_flat_words)
        if words:
            segment["words"] = words
        canonical.append(segment)
    if (
        len(canonical) == 1
        and canonical_flat_words
        and isinstance(segments[0], Mapping)
        and "words" not in segments[0]
    ):
        # A one-segment upstream with only the flat word_segments array has no
        # ambiguous home for its words; keep them on that segment rather than
        # discarding the timing that the upstream actually returned.
        canonical[0]["words"] = canonical_flat_words
    return canonical


def _has_complete_timing(item: Mapping[str, Any]) -> bool:
    """True only when both ``start`` and ``end`` are present and finite."""
    return _finite_number(item.get("start")) is not None and (
        _finite_number(item.get("end")) is not None
    )


def _has_finite_start(item: Mapping[str, Any]) -> bool:
    return _finite_number(item.get("start")) is not None


def _alignment_precision(canonical_segments: list[Mapping[str, Any]]) -> str:
    """Classify what the upstream actually aligned (never ``char``).

    The order is fixed by the contract's own vocabulary:

    * ``word`` - at least one canonical word carries both a finite start and
      end. Words that only carry text (or only one endpoint) are not word
      alignment and do not claim the higher precision;
    * ``segment`` - no usable word timing, but at least one segment carries
      **both** endpoints. A segment with only a start is not a segment-aligned
      interval: the facade cannot state where it ends, and saying ``segment``
      would promise a subtitle the SRT renderer cannot honestly emit;
    * ``none`` - neither. This is the honest answer for an empty result and for
      a document whose timings are missing, and it is what stops a downstream
      consumer from treating timestamps as authoritative.
    """
    for segment in canonical_segments:
        for word in segment.get("words", []):
            if (
                isinstance(word, Mapping)
                and _has_finite_start(word)
                and _finite_number(word.get("end")) is not None
            ):
                return ALIGNMENT_WORD
    for segment in canonical_segments:
        if _has_complete_timing(segment):
            return ALIGNMENT_SEGMENT
    return ALIGNMENT_NONE


def canonical_result_from_envelope(
    envelope: Any, *, model: str
) -> tuple[dict[str, Any], str]:
    """Translate one upstream document into ``(canonical, alignment_precision)``.

    ``model`` is the job's model, not the upstream's echo of it: the canonical
    document must describe the job the client created (PRD section 4.3), and the
    pinned upstream result body does not carry a model field at all.

    Raises :class:`ResultNormalizationError` for anything that is not the pinned
    shape - a non-object body, a missing/non-string ``text`` or ``language``, an
    array where the nested ``segments`` object belongs, a segment without usable
    text, or a ``model`` that is not a string. The returned canonical document
    has been through ``contracts.validate_canonical_result``, so the caller
    cannot record something the public contract would reject.
    """
    if not isinstance(envelope, Mapping):
        raise ResultNormalizationError("upstream result is not a JSON object")
    if not isinstance(model, str) or not model:
        raise ResultNormalizationError("job model is not a non-empty string")

    language = envelope.get("language")
    if not isinstance(language, str):
        raise ResultNormalizationError("upstream result language is not a string")

    text = envelope.get("text")
    if not isinstance(text, str):
        raise ResultNormalizationError("upstream result text is not a string")
    if len(text) > MAX_TEXT_CHARS:
        raise ResultNormalizationError("upstream result text is unreasonably large")

    raw_segments, word_segments = _nested_arrays(envelope)
    canonical_segments = _canonical_segments(raw_segments, word_segments)
    precision = _alignment_precision(canonical_segments)

    try:
        canonical = validate_canonical_result(
            {
                "text": text,
                "language": language,
                "segments": canonical_segments,
                "alignment_precision": precision,
                "backend": BACKEND_NAME,
                "model": model,
                "schema_version": SCHEMA_VERSION,
            }
        )
    except ValueError as exc:  # pragma: no cover - our own construction
        raise ResultNormalizationError(
            f"normalized document failed contract validation: {exc}"
        ) from exc
    return canonical, precision


# --------------------------------------------------------------------------- #
# Artifact rendering
# --------------------------------------------------------------------------- #


def _segment_lines(document: Mapping[str, Any]) -> list[str]:
    texts = []
    for segment in document.get("segments", ()):
        if isinstance(segment, Mapping):
            value = segment.get("text")
            if isinstance(value, str):
                texts.append(value)
    return texts


def _unique_lines(lines: list[str]) -> list[str]:
    """Drop a segment line that exactly repeats the previous non-empty one.

    Nyralei emits one entry per alignment segment, so a short utterance split
    across segments repeats its text in the transcript. Deduplication touches
    *adjacent exact* duplicates only - never a similar line, never a non-adjacent
    one - so the plain-text artifact stays a faithful, if tidier, rendering of
    the canonical segments. The canonical JSON remains the authoritative
    document either way.
    """
    out: list[str] = []
    previous: str | None = None
    for line in lines:
        stripped = line.strip()
        if stripped and stripped == previous:
            continue
        out.append(line)
        previous = stripped or previous
    return out


def render_txt(document: Mapping[str, Any]) -> str:
    """Plain-text artifact: one line per canonical segment, plus a newline.

    The top-level ``text`` is deliberately not used as the body: it is a single
    concatenated blob, while the segments are what the canonical document is
    built from. A result with no segments still yields its ``text`` rather than
    an empty file - an empty TXT artifact for a transcript that exists would be
    a lie about the content.
    """
    lines = _unique_lines(_segment_lines(document))
    if lines:
        body = "\n".join(lines)
    else:
        body = document.get("text") if isinstance(document.get("text"), str) else ""
    return body + "\n"


def _format_srt_timestamp(seconds: float) -> str:
    """``HH:MM:SS,mmm`` for a finite, in-range number of seconds.

    Sub-millisecond precision is truncated rather than rounded: rounding ``1.9999``
    up to ``2,000`` would move a subtitle past the segment it belongs to, and
    truncation is what every subtitle tool does with the same input.
    """
    if not math.isfinite(seconds) or seconds < 0:
        raise ResultNormalizationError("subtitle timestamp is not a usable number")
    if seconds > MAX_SRT_SECONDS:
        raise ResultNormalizationError("subtitle timestamp is out of the SRT range")
    total_ms = int(seconds * 1000.0)
    hours, remainder = divmod(total_ms, 3_600_000)
    minutes, remainder = divmod(remainder, 60_000)
    whole_seconds, milliseconds = divmod(remainder, 1000)
    return f"{hours:02d}:{minutes:02d}:{whole_seconds:02d},{milliseconds:03d}"


def render_srt(document: Mapping[str, Any]) -> tuple[str, int, int]:
    """Render SubRip subtitles; return ``(body, timed, skipped)``.

    Only segments carrying **both** ``start`` and ``end`` become cues. A segment
    with incomplete timing is skipped rather than padded with ``0`` - the
    subtitle would otherwise claim to begin at the start of the recording - and
    the caller uses the skip count to decide whether an SRT artifact may exist
    at all. Cue numbering counts emitted cues, so the file has no gaps when a
    segment in the middle is skipped.
    """
    cues: list[str] = []
    timed = 0
    skipped = 0
    for segment in document.get("segments", ()):
        if not isinstance(segment, Mapping):
            skipped += 1
            continue
        start = _finite_number(segment.get("start"))
        end = _finite_number(segment.get("end"))
        if start is None or end is None or start < 0 or end < 0:
            skipped += 1
            continue
        if start > MAX_SRT_SECONDS or end > MAX_SRT_SECONDS:
            # A timestamp outside the format's range is corrupt, not "skippable
            # content": clamping it would place the cue at a time the upstream
            # never stated.
            raise ResultNormalizationError("subtitle timestamp is out of the SRT range")
        cue_index = timed + 1
        text = segment.get("text")
        cues.append(
            f"{cue_index}\n"
            f"{_format_srt_timestamp(start)} --> {_format_srt_timestamp(end)}\n"
            f"{text if isinstance(text, str) else ''}\n"
        )
        timed += 1
    if not cues:
        return "", 0, skipped
    # Each cue already ends with a newline; a blank line separates cues, which is
    # the conventional SubRip layout and keeps the file readable by every player.
    return "\n".join(cues), timed, skipped


# --------------------------------------------------------------------------- #
# Atomic artifact writing
# --------------------------------------------------------------------------- #


def _fsync_directory(directory: Path) -> None:
    """Best-effort directory ``fsync`` so a rename survives a crash.

    Mirrors ``source_adapters._fsync_directory``: not every platform allows
    opening a directory for ``fsync``, and the rename itself is already atomic,
    so a failure here is not something the caller can act on.
    """
    try:
        fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        try:
            os.close(fd)
        except OSError:  # pragma: no cover - defensive
            pass


def _write_atomic(directory: Path, filename: str, payload: bytes) -> Path:
    """Write ``payload`` to ``directory/filename`` through a temporary file.

    Temporary file in the *same* directory (so ``os.replace`` stays within one
    filesystem and is therefore atomic), ``fsync`` before the rename, then
    ``os.replace`` onto the final name: a reader either sees the previous
    content or the new content, never a half-written file. The temporary file is
    removed on every failure path.
    """
    directory.mkdir(parents=True, exist_ok=True)
    part = directory / f".{filename}.{uuid.uuid4().hex}.part"
    target = directory / filename
    handle = None
    try:
        try:
            handle = open(part, "wb")
        except OSError as exc:
            raise ResultNormalizationError("result storage is not writable") from exc
        try:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        except OSError as exc:
            raise ResultNormalizationError("result storage write failed") from exc
        finally:
            if handle is not None:
                handle.close()
                handle = None
        try:
            os.replace(part, target)
        except OSError as exc:
            raise ResultNormalizationError("result artifact could not be committed") from exc
        _fsync_directory(directory)
    except BaseException:
        if handle is not None:  # pragma: no cover - defensive
            try:
                handle.close()
            except OSError:
                pass
        try:
            part.unlink()
        except OSError:
            pass
        raise
    return target


# --------------------------------------------------------------------------- #
# The recorder seam
# --------------------------------------------------------------------------- #


@dataclass
class ResultNormalizer:
    """Callable result recorder for WP5's reconciler.

    ``record(job_id, document) -> bool``: it normalizes, writes the canonical
    JSON/TXT (and SRT when timing permits), keeps the upstream envelope, and
    returns whether everything is durably on disk. ``True`` lets the reconciler
    complete the job; ``False`` keeps it reconciling, which is the honest
    outcome for a bad document or a full disk.

    The verdict is the whole contract: **no artifact, no ``completed``**. The
    class deliberately does not touch the store - the reconciler owns the
    locator/hash write and the state transition - so there is exactly one writer
    of ``jobs.status`` in the process.

    Idempotency: a second call for the same job rewrites the same three (or two)
    files with byte-identical content and returns the same hash. ``os.replace``
    over an existing file is atomic, so concurrent readers never see a partial
    artifact, and no additional file is created for the same job.
    """

    storage_root: Path
    #: Optional metrics sink (``observability.Metrics``). Only fixed event names
    #: are bumped; a fault in the sink never changes the verdict.
    metrics: Any = None
    #: Bumped on every successful write, and on every refusal. Tests read them;
    #: they carry no job identity.
    writes: int = 0
    refusals: int = 0
    #: Fixed, safe reason token for the most recent refusal (never a message).
    last_refusal_reason: str | None = None
    #: Fallback model for jobs with no explicit binding. Production binds the
    #: model per job through :meth:`bind_model` from the job row.
    default_model: str | None = None
    #: Per-job model bindings, populated by :meth:`bind_model`.
    _models: dict[str, str] = field(default_factory=dict, repr=False)
    #: The most recent successful normalization, for the caller that persists
    #: the locator. ``None`` until a job has been normalized by this instance.
    _last: NormalizedResult | None = field(default=None, repr=False)

    # -- paths -------------------------------------------------------------- #

    def results_dir(self, job_id: str) -> Path:
        """``<storage_root>/results/<job_id>`` for a validated job id.

        The job id is facade-generated, but it is validated here all the same:
        it becomes a path segment, and a caller that one day passes something
        else must get a refusal rather than a traversal.
        """
        if not isinstance(job_id, str) or not job_id:
            raise ResultNormalizationError("job id is not a non-empty string")
        if job_id in (".", "..") or any(
            char
            not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
            for char in job_id
        ):
            raise ResultNormalizationError("job id is not a safe path segment")
        return Path(self.storage_root) / RESULTS_DIRNAME / job_id

    def relative_path(self, job_id: str, filename: str) -> str:
        """POSIX-relative locator key for one artifact (what the store records)."""
        return f"{RESULTS_DIRNAME}/{job_id}/{filename}"

    # -- the seam ----------------------------------------------------------- #

    def __call__(self, job_id: str, document: Mapping[str, Any]) -> bool:
        """Normalize and persist; return whether the job may be completed.

        Never raises. A malformed upstream document, an unwritable storage root
        and an out-of-range timestamp all become ``False`` with a fixed reason
        token, because the reconciler's contract is a boolean and an exception
        escaping here would be indistinguishable from a crash in its own code.
        """
        try:
            # ``model`` is read from the document the reconciler handed over
            # only when the caller supplied one; the reconciler passes the
            # upstream body alone, so the model comes from the job row through
            # ``model_for_job`` when it was bound. See ``bind_model``.
            return self.record(job_id, document)
        except ResultNormalizationError as exc:
            self._refuse(type(exc).__name__)
            return False
        except OSError:  # pragma: no cover - mapped by ``_write_atomic``
            self._refuse("storage_error")
            return False
        except Exception as exc:  # pragma: no cover - defensive
            self._refuse(type(exc).__name__)
            return False

    def record(self, job_id: str, document: Mapping[str, Any]) -> bool:
        """Normalization + persistence for one upstream document."""
        model = self._model_for(job_id)
        if model is None:
            self._refuse("model_unknown")
            return False
        try:
            canonical, precision = canonical_result_from_envelope(document, model=model)
        except ResultNormalizationError as exc:
            self._refuse(type(exc).__name__)
            return False

        directory = self.results_dir(job_id)
        canonical_bytes = _canonical_bytes(canonical)
        upstream_bytes = _upstream_bytes(document)

        try:
            _write_atomic(directory, RESULT_JSON_FILENAME, canonical_bytes)
            _write_atomic(directory, RESULT_TXT_FILENAME, render_txt(canonical).encode("utf-8"))
            srt_body, timed, _skipped = render_srt(canonical)
            # The SRT artifact exists **only** when at least one segment carried
            # both endpoints. Otherwise it is not written at all and the locator
            # simply has no ``srt`` key, so the route answers 404 rather than
            # serving a fabricated file.
            if timed > 0:
                _write_atomic(directory, RESULT_SRT_FILENAME, srt_body.encode("utf-8"))
            else:
                self._remove_quietly(directory / RESULT_SRT_FILENAME)
            _write_atomic(directory, UPSTREAM_FILENAME, upstream_bytes)
        except ResultNormalizationError as exc:
            self._refuse(type(exc).__name__)
            return False
        except OSError as exc:  # pragma: no cover - mapped by ``_write_atomic``
            self._refuse(type(exc).__name__)
            return False

        self._last = NormalizedResult(
            document=canonical,
            artifacts=self._artifacts(job_id, srt_generated=timed > 0),
            sha256=hashlib.sha256(canonical_bytes).hexdigest(),
            upstream_sha256=hashlib.sha256(upstream_bytes).hexdigest(),
            alignment_precision=precision,
            timed_segments=timed,
            untimed_segments=max(0, len(canonical["segments"]) - timed),
            srt_generated=timed > 0,
        )
        self.writes += 1
        self.last_refusal_reason = None
        self._count("result_normalized")
        return True

    @property
    def last(self) -> NormalizedResult | None:
        """The most recent successful normalization, for the locator writer."""
        return self._last

    # -- model binding ------------------------------------------------------ #

    def _model_for(self, job_id: str) -> str | None:
        """The job's model, as bound by the store or the caller.

        The reconciler hands the recorder a raw upstream document, which (per
        the pinned contract) contains no model field, while the canonical result
        must carry the job's model (PRD section 4.3). The binding therefore has
        to come from outside the document, and it is resolved in this order:

        1. a per-job binding recorded through :meth:`bind_model` (production:
           the app wires a store lookup here);
        2. a default model configured on the normalizer (tests, and a
           deployment with a single fixed model).

        No third fallback exists: guessing a model would put a value in the
        public document that the job never asked for.
        """
        bound = self._models.get(job_id)
        if isinstance(bound, str) and bound:
            return bound
        return self.default_model

    def bind_model(self, job_id: str, model: str) -> None:
        """Pin the model this job's canonical result must carry."""
        if isinstance(model, str) and model:
            self._models[job_id] = model

    def set_default_model(self, model: str | None) -> None:
        """Fallback model for jobs with no explicit binding."""
        self.default_model = model if isinstance(model, str) and model else None

    # -- artifacts ---------------------------------------------------------- #

    def _artifacts(self, job_id: str, *, srt_generated: bool) -> dict[str, str]:
        artifacts = {
            "json": self.relative_path(job_id, RESULT_JSON_FILENAME),
            "txt": self.relative_path(job_id, RESULT_TXT_FILENAME),
        }
        if srt_generated:
            artifacts["srt"] = self.relative_path(job_id, RESULT_SRT_FILENAME)
        return artifacts

    def _remove_quietly(self, path: Path) -> None:
        """Remove a stale artifact (a previous run's SRT) without failing."""
        try:
            path.unlink()
        except OSError:
            pass

    # -- internals ---------------------------------------------------------- #

    def _refuse(self, reason: str) -> None:
        self.refusals += 1
        self.last_refusal_reason = reason
        self._count("result_normalization_refused")

    def _count(self, name: str) -> None:
        bump = getattr(self.metrics, "bump", None)
        if bump is None:
            return
        try:
            bump(name)
        except Exception:  # pragma: no cover - defensive
            return


def _canonical_bytes(document: Mapping[str, Any]) -> bytes:
    """Canonical JSON bytes: sorted keys, compact, UTF-8 preserved.

    Sorted and compact so the same document always hashes to the same value -
    the hash is stored on the job row and checked again on every read, so it
    must not depend on dictionary insertion order.
    """
    return json.dumps(
        dict(document), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def _upstream_bytes(document: Mapping[str, Any]) -> bytes:
    """Verbatim upstream envelope, serialized deterministically.

    The *values* are untouched - the whole point of keeping it is provenance -
    but the serialization is sorted and compact so the file is stable across
    runs and its digest is reproducible.
    """
    try:
        return json.dumps(
            dict(document), sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ResultNormalizationError("upstream result is not serializable") from exc
