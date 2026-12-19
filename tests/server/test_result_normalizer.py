"""WP6 result normalization and artifact tests (A11, A12).

Scope: ``stt_hub.result_normalizer`` - the translation from the pinned upstream
*envelope* (top-level ``language``/``text``/``segments`` where ``segments`` is an
**object** holding the ``segments`` and ``word_segments`` arrays) into the
facade's canonical result, plus the JSON/TXT/SRT artifacts and the provenance
copy.

The properties under test, one section each:

1. the field mapping, including ``speaker`` pass-through and the nested shape;
2. **never fabricating timing** - a missing key stays missing, and the assertion
   is written so that a fabricated ``0`` or a substituted ``null`` fails;
3. ``alignment_precision`` classification (``none``/``segment``/``word``, never
   ``char``);
4. a structurally invalid envelope is a *bad result*, not a completed job: the
   recorder refuses, which is exactly the seam WP5's bad-result test drives;
5. artifact contents, the SRT generation rule and its skip rule, and the hash;
6. atomicity, idempotence and non-overwrite of a terminal job.

Every literal is a placeholder: ``.invalid`` hosts, invented ids, four zero bytes
for "audio", and ``text-1``/``text-2`` from the WP0 fixtures (A15). No network,
no store, no socket: the normalizer is pure file I/O inside ``tmp_path``.
"""

from __future__ import annotations

import hashlib
import json
import struct
from pathlib import Path
from typing import Any

import pytest

from stt_hub import contracts as c
from stt_hub.result_normalizer import (
    ALIGNMENT_NONE,
    ALIGNMENT_SEGMENT,
    ALIGNMENT_WORD,
    BACKEND_NAME,
    MAX_SRT_SECONDS,
    RESULT_JSON_FILENAME,
    RESULT_SRT_FILENAME,
    RESULT_TXT_FILENAME,
    UPSTREAM_FILENAME,
    ResultNormalizationError,
    ResultNormalizer,
    canonical_result_from_envelope,
    render_srt,
    render_txt,
)

MODEL = "whisperx-large-v3"
JOB_ID = "tr_" + "a" * 32

#: Sanitized placeholder text, matching the WP0 fixtures.
TEXT_1 = "text-1"
TEXT_2 = "text-2"


# --------------------------------------------------------------------------- #
# Envelope builders
# --------------------------------------------------------------------------- #


def envelope(
    *,
    text: str = f"{TEXT_1} {TEXT_2}",
    language: str = "zh",
    segments: Any = None,
    word_segments: Any = None,
) -> dict[str, Any]:
    """One pinned-shape upstream envelope.

    ``segments``/``word_segments`` default to a two-segment document with real
    timing and one word timing, i.e. the positive case from the WP0 fixture.
    Passing ``None`` for either uses the default; an explicit value (including a
    list, a string or ``{}``) is used verbatim so the negative cases can build the
    wrong shapes.
    """
    if segments is None:
        segments = [
            {
                "id": 0,
                "seek": 0,
                "start": 0.0,
                "end": 1.0,
                "text": TEXT_1,
                "speaker": None,
                "words": [{"word": TEXT_1, "start": 0.0, "end": 0.5, "score": 0.5}],
            },
            {
                "id": 1,
                "seek": 0,
                "start": 1.0,
                "end": 2.0,
                "text": TEXT_2,
                "speaker": "SPEAKER_00",
                "words": [],
            },
        ]
    if word_segments is None:
        word_segments = [
            {"word": TEXT_1, "start": 0.0, "end": 0.5, "score": 0.5, "speaker": None}
        ]
    return {
        "language": language,
        "text": text,
        "segments": {"segments": segments, "word_segments": word_segments},
    }


@pytest.fixture()
def normalizer(tmp_path: Path) -> ResultNormalizer:
    instance = ResultNormalizer(
        storage_root=tmp_path / "storage", default_model=MODEL
    )
    instance.bind_model(JOB_ID, MODEL)
    return instance


def results_dir(tmp_path: Path) -> Path:
    return tmp_path / "storage" / "results" / JOB_ID


# --------------------------------------------------------------------------- #
# 1. Field mapping (A11)
# --------------------------------------------------------------------------- #


def test_the_nested_envelope_maps_onto_the_canonical_shape() -> None:
    """Every canonical field is derived from the pinned nested envelope.

    The upstream body is ``{language, text, segments: {segments, word_segments}}``
    and the canonical document is ``{text, language, segments[], ...}``. This is
    the single translation the facade performs, so it is asserted field by field
    rather than by comparing to another translation of the same data.
    """
    canonical, precision = canonical_result_from_envelope(envelope(), model=MODEL)

    assert set(canonical) == {
        "text",
        "language",
        "segments",
        "alignment_precision",
        "backend",
        "model",
        "schema_version",
    }
    assert canonical["text"] == f"{TEXT_1} {TEXT_2}"
    assert canonical["language"] == "zh"
    assert canonical["backend"] == BACKEND_NAME == "nyralei"
    assert canonical["model"] == MODEL
    assert canonical["schema_version"] == c.SCHEMA_VERSION == "2"
    assert canonical["alignment_precision"] == precision == ALIGNMENT_WORD
    assert [segment["text"] for segment in canonical["segments"]] == [TEXT_1, TEXT_2]
    assert [segment["start"] for segment in canonical["segments"]] == [0.0, 1.0]
    assert [segment["end"] for segment in canonical["segments"]] == [1.0, 2.0]

    # The result is a *valid* canonical document by the frozen contract.
    assert c.validate_canonical_result(canonical) == canonical


def test_upstream_only_fields_do_not_leak_into_the_canonical_document() -> None:
    """``id``/``seek``/``score`` and the raw ``word`` spelling stay behind.

    Word timing is now public, but the canonical word shape uses ``text`` and
    carries only documented fields; upstream bookkeeping is still dropped.
    """
    canonical, _precision = canonical_result_from_envelope(envelope(), model=MODEL)
    for upstream_only in ("id", "seek", "score"):
        assert upstream_only not in canonical["segments"][0]
    canonical_words = canonical["segments"][0]["words"]
    assert canonical_words == [{"text": TEXT_1, "start": 0.0, "end": 0.5}]
    assert "word" not in canonical_words[0]


def test_the_model_comes_from_the_job_not_from_the_document() -> None:
    """PRD 4.3: the canonical ``model`` describes the job the client created.

    The pinned upstream result body carries no model field at all, so a
    normalizer that read one from the document would be reading nothing - and one
    that defaulted to a constant would publish a model the job never asked for.
    """
    canonical, _precision = canonical_result_from_envelope(
        envelope(), model="placeholder-model-from-job"
    )
    assert canonical["model"] == "placeholder-model-from-job"


def test_speaker_values_pass_through_unchanged_including_null() -> None:
    """``speaker`` is upstream vocabulary and is never rewritten.

    The facade is not a diarization authority: ``SPEAKER_00`` keeps its exact
    spelling, a ``null`` stays ``null``, and no numbering scheme is invented. A
    normalizer that re-labelled speakers would silently break every client that
    correlates speakers across jobs.
    """
    document = envelope(
        segments=[
            {"text": TEXT_1, "start": 0.0, "end": 1.0, "speaker": "SPEAKER_00"},
            {"text": TEXT_2, "start": 1.0, "end": 2.0, "speaker": "SPEAKER_01"},
            {"text": "text-3", "start": 2.0, "end": 3.0, "speaker": None},
            {"text": "text-4", "start": 3.0, "end": 4.0},
        ]
    )
    canonical, _precision = canonical_result_from_envelope(document, model=MODEL)
    assert [segment["speaker"] for segment in canonical["segments"]] == [
        "SPEAKER_00",
        "SPEAKER_01",
        None,
        None,
    ]


def test_multiple_speakers_are_preserved_without_renumbering() -> None:
    """Nothing about the speaker set is inferred, sorted or collapsed."""
    speakers = ["SPEAKER_03", "SPEAKER_00", "SPEAKER_07", "SPEAKER_00"]
    document = envelope(
        segments=[
            {"text": f"text-{index}", "start": float(index), "end": float(index + 1), "speaker": name}
            for index, name in enumerate(speakers)
        ]
    )
    canonical, _precision = canonical_result_from_envelope(document, model=MODEL)
    assert [segment["speaker"] for segment in canonical["segments"]] == speakers


def test_a_non_string_speaker_becomes_null_rather_than_a_stringified_value() -> None:
    """A speaker the contract cannot express is reported as "no speaker".

    Stringifying an upstream number or object would put a value into the public
    document that the execution plane never produced.
    """
    document = envelope(
        segments=[{"text": TEXT_1, "start": 0.0, "end": 1.0, "speaker": 7}]
    )
    canonical, _precision = canonical_result_from_envelope(document, model=MODEL)
    assert canonical["segments"][0]["speaker"] is None


def test_empty_segments_still_produces_a_valid_document() -> None:
    """A transcript with no segments is a valid result, not an error.

    The precision is ``none`` and the artifact set is JSON+TXT only; refusing
    here would turn a legitimately short (or empty) recording into a job that
    never completes.
    """
    canonical, precision = canonical_result_from_envelope(
        envelope(text="", segments=[], word_segments=[]), model=MODEL
    )
    assert canonical["segments"] == []
    assert canonical["text"] == ""
    assert precision == ALIGNMENT_NONE
    assert c.validate_canonical_result(canonical) == canonical


# --------------------------------------------------------------------------- #
# 2. Never fabricate timing
# --------------------------------------------------------------------------- #


def test_a_segment_without_timing_has_no_timing_keys_at_all() -> None:
    """The missing keys stay missing - not ``0``, not a substituted value.

    The assertion is written as an explicit key-presence check *and* a value
    check, because ``segment.get("start") == 0`` would also be true for a
    fabricated zero and ``segment["start"] is None`` would be true for an
    explicit null. Only "the key is absent" is the honest rendering of "the
    upstream did not say".
    """
    document = envelope(
        segments=[{"id": 0, "text": TEXT_1, "speaker": None}], word_segments=[]
    )
    canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    segment = canonical["segments"][0]

    assert "start" not in segment, "a missing start must not be materialized"
    assert "end" not in segment, "a missing end must not be materialized"
    assert 0 not in segment.values(), "a missing timing must not become a fabricated 0"
    # The surviving keys are exactly the ones the upstream really supplied.
    assert segment == {"text": TEXT_1, "speaker": None}
    assert precision == ALIGNMENT_NONE


def test_a_segment_with_only_a_start_keeps_only_the_start() -> None:
    """Half a timing is not a timing: the missing half is not invented.

    A fabricated ``end`` would produce a subtitle cue of invented length, and a
    fabricated ``0`` would place the cue at the start of the recording.
    """
    document = envelope(
        segments=[{"text": TEXT_1, "start": 1.0, "speaker": None}], word_segments=[]
    )
    canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    segment = canonical["segments"][0]

    assert segment == {"text": TEXT_1, "start": 1.0, "speaker": None}
    assert "end" not in segment
    assert 0.0 not in [value for key, value in segment.items() if key in ("start", "end")]
    assert precision == ALIGNMENT_NONE, "an open-ended segment is not segment-aligned"


def test_a_segment_with_only_an_end_keeps_only_the_end() -> None:
    document = envelope(
        segments=[{"text": TEXT_1, "end": 2.0, "speaker": None}], word_segments=[]
    )
    canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    segment = canonical["segments"][0]
    assert segment == {"text": TEXT_1, "end": 2.0, "speaker": None}
    assert "start" not in segment
    assert precision == ALIGNMENT_NONE


def test_a_non_numeric_timing_is_dropped_rather_than_coerced() -> None:
    """``"1.0"`` is not a timing the upstream stated *as a number*.

    Parsing the string would fabricate a value in a domain the contract defines
    as numeric, and the WP0 negative fixture records exactly this input.
    """
    document = envelope(
        segments=[
            {"text": TEXT_1, "start": "1.0", "end": 2.0, "speaker": None},
            {"text": TEXT_2, "start": True, "end": False, "speaker": None},
        ],
        word_segments=[],
    )
    canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    assert canonical["segments"][0] == {"text": TEXT_1, "end": 2.0, "speaker": None}
    assert "start" not in canonical["segments"][0]
    # ``True`` is an ``int`` in Python and must not become ``1.0``.
    assert canonical["segments"][1] == {"text": TEXT_2, "speaker": None}
    assert precision == ALIGNMENT_NONE


def test_non_finite_timing_is_dropped() -> None:
    """NaN and infinity are not timestamps and never reach the document."""
    document = envelope(
        segments=[
            {"text": TEXT_1, "start": float("nan"), "end": float("inf"), "speaker": None}
        ],
        word_segments=[],
    )
    canonical, _precision = canonical_result_from_envelope(document, model=MODEL)
    segment = canonical["segments"][0]
    assert "start" not in segment
    assert "end" not in segment


def test_an_explicit_null_timing_never_becomes_zero() -> None:
    """``null`` and "absent" both mean unknown; neither means ``0.0``.

    The contract normalizes an explicit ``null`` away entirely (WP0 evidence);
    what matters here is that the facade does not *substitute* ``0.0`` for it.
    """
    document = envelope(
        segments=[{"text": TEXT_1, "start": None, "end": None, "speaker": None}],
        word_segments=[],
    )
    canonical, _precision = canonical_result_from_envelope(document, model=MODEL)
    segment = canonical["segments"][0]
    assert "start" not in segment
    assert "end" not in segment
    assert 0 not in segment.values()
    assert 0.0 not in segment.values()


def test_zero_is_preserved_when_the_upstream_really_said_zero() -> None:
    """The mirror image: a real ``0.0`` survives.

    Without this test "never fabricate" could be satisfied by dropping every
    zero, which would throw away the most common timestamp there is.
    """
    document = envelope(
        segments=[{"text": TEXT_1, "start": 0.0, "end": 0.5, "speaker": None}],
        word_segments=[],
    )
    canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    assert canonical["segments"][0]["start"] == 0.0
    assert canonical["segments"][0]["end"] == 0.5
    assert precision == ALIGNMENT_SEGMENT


# --------------------------------------------------------------------------- #
# 3. alignment_precision
# --------------------------------------------------------------------------- #


def test_word_precision_requires_a_word_carrying_a_usable_time() -> None:
    document = envelope(
        word_segments=[{"word": TEXT_1, "start": 0.0, "end": 0.5, "speaker": None}]
    )
    _canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    assert precision == ALIGNMENT_WORD


def test_word_segments_without_any_time_are_not_word_alignment() -> None:
    """The array's presence proves words, not placement.

    Claiming ``word`` here would promise word-level timestamps a client can rely
    on while every one of them is missing - a precision claim is a statement
    about the data, not about the field's existence.
    """
    document = envelope(
        segments=[
            {"text": TEXT_1, "start": 0.0, "end": 1.0, "speaker": None},
            {"text": TEXT_2, "start": 1.0, "end": 2.0, "speaker": None},
        ],
        word_segments=[{"word": TEXT_1, "score": 0.5}],
    )
    _canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    assert precision == ALIGNMENT_SEGMENT


def test_word_segments_with_only_an_end_are_not_word_alignment() -> None:
    """The usable-time test is on ``start``, the field a consumer orders by."""
    document = envelope(
        segments=[
            {"text": TEXT_1, "start": 0.0, "end": 1.0, "speaker": None},
            {"text": TEXT_2, "start": 1.0, "end": 2.0, "speaker": None},
        ],
        word_segments=[{"word": TEXT_1, "end": 0.5}],
    )
    _canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    assert precision == ALIGNMENT_SEGMENT


def test_segment_precision_requires_a_complete_segment() -> None:
    document = envelope(
        segments=[{"text": TEXT_1, "start": 0.0, "end": 1.0, "speaker": None}],
        word_segments=[],
    )
    _canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    assert precision == ALIGNMENT_SEGMENT


def test_none_precision_when_nothing_is_aligned() -> None:
    document = envelope(
        segments=[{"text": TEXT_1, "speaker": None}], word_segments=[]
    )
    _canonical, precision = canonical_result_from_envelope(document, model=MODEL)
    assert precision == ALIGNMENT_NONE


def test_char_precision_can_never_be_produced() -> None:
    """``char`` belongs to M2 and is not in this module's vocabulary at all.

    Asserted structurally (the module's constants) *and* behaviourally (the
    domain of every possible input), so a future edit that introduced a ``char``
    branch would fail even if no current input reached it.
    """
    import stt_hub.result_normalizer as normalizer_module

    produced = {
        normalizer_module.ALIGNMENT_NONE,
        normalizer_module.ALIGNMENT_SEGMENT,
        normalizer_module.ALIGNMENT_WORD,
    }
    assert produced <= c.ALIGNMENT_PRECISIONS
    assert "char" not in produced
    assert "char" not in c.ALIGNMENT_PRECISIONS

    for document in (
        envelope(),
        envelope(segments=[], word_segments=[]),
        envelope(segments=[{"text": TEXT_1, "speaker": None}], word_segments=[]),
        envelope(word_segments=[{"word": TEXT_1}]),
    ):
        _canonical, precision = canonical_result_from_envelope(document, model=MODEL)
        assert precision != "char"
        assert precision in produced


# --------------------------------------------------------------------------- #
# 4. Bad results are refusals, not completions (bridging WP5)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "document, reason",
    [
        # `segments` is an **array** (the OpenAI shape), not the pinned object.
        ({"language": "zh", "text": TEXT_1, "segments": [{"text": TEXT_1}]}, "array"),
        # `text` missing entirely.
        ({"language": "zh", "segments": {"segments": [], "word_segments": []}}, "no text"),
        # `text` not a string.
        (
            {"language": "zh", "text": 5, "segments": {"segments": [], "word_segments": []}},
            "non-string text",
        ),
        # `language` missing.
        ({"text": TEXT_1, "segments": {"segments": [], "word_segments": []}}, "no language"),
        # `segments` missing entirely.
        ({"language": "zh", "text": TEXT_1}, "no segments"),
        # The nested object is there but `segments` inside it is not an array.
        (
            {"language": "zh", "text": TEXT_1, "segments": {"segments": "nope", "word_segments": []}},
            "segments not a list",
        ),
        # `word_segments` present but not an array.
        (
            {
                "language": "zh",
                "text": TEXT_1,
                "segments": {"segments": [], "word_segments": {}},
            },
            "word_segments not a list",
        ),
        # A segment with no usable text.
        (
            {"language": "zh", "text": TEXT_1, "segments": {"segments": [{"start": 0.0}], "word_segments": []}},
            "segment without text",
        ),
        # A segment that is not an object.
        (
            {"language": "zh", "text": TEXT_1, "segments": {"segments": ["nope"], "word_segments": []}},
            "segment not an object",
        ),
    ],
)
def test_a_structurally_invalid_envelope_is_refused(
    document: dict[str, Any], reason: str
) -> None:
    """The bad-result bridge to WP5's ``test_..._bad_result`` case.

    WP5 records that a result document which violates the pinned shape must
    **not** complete a job: its fake answers 200 with a non-nested body and the
    reconciler keeps reconciling. That test drives the reconciler; this one
    drives the *recorder* the reconciler calls. Both must refuse, and this is the
    half that decides it: ``canonical_result_from_envelope`` raises rather than
    reading zero segments out of a shape it does not recognise, because an empty
    transcript is a worse answer than "not yet".
    """
    with pytest.raises(ResultNormalizationError):
        canonical_result_from_envelope(document, model=MODEL)


@pytest.mark.parametrize("document", [None, [], "text", 5, True])
def test_a_non_object_body_is_refused(document: Any) -> None:
    with pytest.raises(ResultNormalizationError):
        canonical_result_from_envelope(document, model=MODEL)


def test_a_missing_model_is_refused_rather_than_defaulted() -> None:
    """No usable model means no canonical document.

    Guessing would publish a model the job never asked for; the app resolves the
    model from the job row precisely so this cannot happen in production.
    """
    for model in ("", None, 5):
        with pytest.raises(ResultNormalizationError):
            canonical_result_from_envelope(envelope(), model=model)  # type: ignore[arg-type]


def test_the_recorder_returns_false_for_a_bad_result_and_writes_nothing(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """The verdict is ``False``; no artifact, no half-written file.

    ``False`` is the whole contract with the reconciler: it keeps the job
    reconciling instead of marking it ``completed`` with nothing stored.
    """
    bad = {"language": "zh", "segments": [{"start": 0.0, "end": 1.0, "text": TEXT_1}]}
    assert normalizer(JOB_ID, bad) is False
    assert normalizer.refusals == 1
    assert normalizer.last_refusal_reason == "ResultNormalizationError"
    assert normalizer.writes == 0
    assert normalizer.last is None
    assert not results_dir(tmp_path).exists()


def test_the_recorder_never_raises_even_for_an_unserializable_document(
    normalizer: ResultNormalizer,
) -> None:
    """A recorder that raises would be indistinguishable from a crash in WP5."""

    class Hostile:
        def __repr__(self) -> str:  # pragma: no cover - never called
            raise RuntimeError("no repr for you")

    document = envelope()
    document["segments"]["segments"][0]["speaker"] = Hostile()
    assert normalizer(JOB_ID, document) is False
    assert normalizer.last_refusal_reason == "ResultNormalizationError"


def test_the_recorder_refuses_when_no_model_is_known(tmp_path: Path) -> None:
    """A job with no model binding and no default is refused, not guessed."""
    instance = ResultNormalizer(storage_root=tmp_path / "storage")
    assert instance(JOB_ID, envelope()) is False
    assert instance.last_refusal_reason == "model_unknown"


# --------------------------------------------------------------------------- #
# 5. Artifacts: contents, generation rules, hashes (A12)
# --------------------------------------------------------------------------- #


def test_a_successful_normalization_writes_json_txt_srt_and_provenance(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    assert normalizer(JOB_ID, envelope()) is True
    directory = results_dir(tmp_path)
    assert sorted(path.name for path in directory.iterdir()) == sorted(
        [
            RESULT_JSON_FILENAME,
            RESULT_TXT_FILENAME,
            RESULT_SRT_FILENAME,
            UPSTREAM_FILENAME,
        ]
    )


def test_the_json_artifact_is_the_canonical_document(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    assert normalizer(JOB_ID, envelope()) is True
    canonical = json.loads((results_dir(tmp_path) / RESULT_JSON_FILENAME).read_bytes())
    assert canonical == normalizer.last.document
    assert c.validate_canonical_result(canonical) == canonical


def test_the_txt_artifact_matches_the_canonical_segments(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    assert normalizer(JOB_ID, envelope()) is True
    body = (results_dir(tmp_path) / RESULT_TXT_FILENAME).read_text(encoding="utf-8")
    assert body == f"{TEXT_1}\n{TEXT_2}\n"
    assert normalizer.last.document["segments"] == [
        {
            "text": TEXT_1,
            "start": 0.0,
            "end": 1.0,
            "speaker": None,
            "words": [{"text": TEXT_1, "start": 0.0, "end": 0.5}],
        },
        {"text": TEXT_2, "start": 1.0, "end": 2.0, "speaker": "SPEAKER_00"},
    ]


def test_the_srt_artifact_has_well_formed_in_bounds_timestamps(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """Every cue is ``index / start --> end / text`` with in-range stamps.

    Parsed and checked numerically rather than compared against a literal string:
    a literal would pass even if the renderer emitted ``99`` hours for a
    two-second clip, which is the failure this asserts against.
    """
    assert normalizer(JOB_ID, envelope()) is True
    body = (results_dir(tmp_path) / RESULT_SRT_FILENAME).read_text(encoding="utf-8")

    blocks = [block for block in body.split("\n\n") if block.strip()]
    assert len(blocks) == 2
    for index, block in enumerate(blocks, start=1):
        lines = block.split("\n")
        assert lines[0] == str(index)
        start_text, _arrow, end_text = lines[1].partition(" --> ")
        assert _arrow == " --> "
        start = _parse_srt_timestamp(start_text)
        end = _parse_srt_timestamp(end_text)
        assert 0.0 <= start <= end <= 100 * 3600
        assert lines[2] in (TEXT_1, TEXT_2)

    assert _parse_srt_timestamp(blocks[0].split("\n")[1].split(" --> ")[0]) == 0.0
    assert _parse_srt_timestamp(blocks[0].split("\n")[1].split(" --> ")[1]) == 1.0
    assert _parse_srt_timestamp(blocks[1].split("\n")[1].split(" --> ")[1]) == 2.0


def test_the_srt_artifact_is_byte_identical_to_the_renderer(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    assert normalizer(JOB_ID, envelope()) is True
    expected, timed, _skipped = render_srt(normalizer.last.document)
    assert timed == 2
    assert (results_dir(tmp_path) / RESULT_SRT_FILENAME).read_text(
        encoding="utf-8"
    ) == expected


def test_the_txt_artifact_is_byte_identical_to_the_renderer(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    assert normalizer(JOB_ID, envelope()) is True
    assert (results_dir(tmp_path) / RESULT_TXT_FILENAME).read_text(
        encoding="utf-8"
    ) == render_txt(normalizer.last.document)


def test_no_srt_is_generated_without_complete_timing(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """The generation rule: at least one segment needs **both** timestamps.

    The locator simply has no ``srt`` key, which is what makes the artifact
    route answer an honest 404 instead of serving a fabricated file or raising
    a 500.
    """
    document = envelope(
        segments=[
            {"text": TEXT_1, "speaker": None},
            {"text": TEXT_2, "start": 1.0, "speaker": None},
        ],
        word_segments=[],
    )
    assert normalizer(JOB_ID, document) is True
    assert not (results_dir(tmp_path) / RESULT_SRT_FILENAME).exists()
    assert "srt" not in normalizer.last.artifacts
    assert normalizer.last.srt_generated is False
    assert normalizer.last.timed_segments == 0
    assert normalizer.last.untimed_segments == 2
    # The two mandatory artifacts are still there.
    assert set(normalizer.last.artifacts) == {"json", "txt"}


def test_segments_without_timing_are_skipped_never_padded_with_zero(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """An untimed segment in the middle produces no cue at all.

    Padding with ``0`` would place that line at the start of the recording, and
    numbering would develop a hole if the skipped cue kept its index.
    """
    document = envelope(
        segments=[
            {"text": TEXT_1, "start": 0.0, "end": 1.0, "speaker": None},
            {"text": "untimed", "speaker": None},
            {"text": TEXT_2, "start": 2.0, "end": 3.0, "speaker": None},
        ],
        word_segments=[],
    )
    assert normalizer(JOB_ID, document) is True
    body = (results_dir(tmp_path) / RESULT_SRT_FILENAME).read_text(encoding="utf-8")

    assert "untimed" not in body
    assert "00:00:00,000 --> 00:00:01,000" in body
    assert "00:00:02,000 --> 00:00:03,000" in body
    indices = [block.split("\n")[0] for block in body.split("\n\n") if block.strip()]
    assert indices == ["1", "2"], "cue numbering must not have a hole"
    assert normalizer.last.timed_segments == 2
    assert normalizer.last.untimed_segments == 1


def test_a_single_word_segment_alone_does_not_enable_srt(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """Word timings are not segment timings.

    The SRT is built from segments; a document whose only timing is at word
    level has no cue to emit, and inventing one from the words is not this
    module's job.
    """
    document = envelope(
        segments=[{"text": TEXT_1, "speaker": None}],
        word_segments=[{"word": TEXT_1, "start": 0.0, "end": 0.5}],
    )
    assert normalizer(JOB_ID, document) is True
    assert normalizer.last.alignment_precision == ALIGNMENT_WORD
    assert not (results_dir(tmp_path) / RESULT_SRT_FILENAME).exists()
    assert "srt" not in normalizer.last.artifacts


def test_an_out_of_range_timestamp_refuses_the_whole_result(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """Beyond ``99:59:59,999`` the format cannot express the value.

    Clamping would silently place the cue at a time the upstream never stated,
    so the result is refused - the job stays reconciling rather than publishing
    a subtitle file that plays at the wrong moment.
    """
    document = envelope(
        segments=[
            {
                "text": TEXT_1,
                "start": 0.0,
                "end": MAX_SRT_SECONDS * 2,
                "speaker": None,
            }
        ],
        word_segments=[],
    )
    assert normalizer(JOB_ID, document) is False
    assert normalizer.last_refusal_reason == "ResultNormalizationError"


def test_the_recorded_hash_matches_the_json_artifact_bytes(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """``jobs.result_sha256`` is what the route re-checks on every read."""
    assert normalizer(JOB_ID, envelope()) is True
    body = (results_dir(tmp_path) / RESULT_JSON_FILENAME).read_bytes()
    assert normalizer.last.sha256 == hashlib.sha256(body).hexdigest()
    assert len(normalizer.last.sha256) == 64


def test_the_upstream_envelope_is_kept_verbatim_for_provenance(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """``upstream.json`` holds the *original* values, not the canonical ones.

    Its purpose is traceability: the canonical document is a translation, so the
    only way to answer "what did the execution plane actually return" later is to
    keep what it returned. It is stored beside the artifacts and is deliberately
    never served by an API route.
    """
    document = envelope()
    assert normalizer(JOB_ID, document) is True
    stored = json.loads((results_dir(tmp_path) / UPSTREAM_FILENAME).read_bytes())

    assert stored == document
    # Values the canonical document dropped are still present here.
    assert stored["segments"]["segments"][0]["id"] == 0
    assert stored["segments"]["segments"][0]["words"][0]["score"] == 0.5
    assert normalizer.last.upstream_sha256 == hashlib.sha256(
        (results_dir(tmp_path) / UPSTREAM_FILENAME).read_bytes()
    ).hexdigest()


def test_the_upstream_copy_is_not_the_canonical_document(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """The two files describe the same transcript in different shapes."""
    assert normalizer(JOB_ID, envelope()) is True
    directory = results_dir(tmp_path)
    upstream = json.loads((directory / UPSTREAM_FILENAME).read_bytes())
    canonical = json.loads((directory / RESULT_JSON_FILENAME).read_bytes())
    assert upstream != canonical
    assert isinstance(upstream["segments"], dict)
    assert isinstance(canonical["segments"], list)


def test_only_the_canonical_json_is_hashed_into_result_sha256(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """The stored hash is the one the route compares against, so it must be the
    JSON artifact's - not the TXT's, the SRT's or the upstream copy's."""
    assert normalizer(JOB_ID, envelope()) is True
    directory = results_dir(tmp_path)
    digest = normalizer.last.sha256
    assert digest == hashlib.sha256((directory / RESULT_JSON_FILENAME).read_bytes()).hexdigest()
    assert digest != hashlib.sha256((directory / RESULT_TXT_FILENAME).read_bytes()).hexdigest()
    assert digest != hashlib.sha256((directory / UPSTREAM_FILENAME).read_bytes()).hexdigest()


def test_the_locator_document_names_only_artifacts_that_exist(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    assert normalizer(JOB_ID, envelope()) is True
    locator = json.loads(normalizer.last.locator_json())
    assert set(locator) == {"artifacts"}
    assert locator["artifacts"] == {
        "json": f"results/{JOB_ID}/result.json",
        "txt": f"results/{JOB_ID}/result.txt",
        "srt": f"results/{JOB_ID}/result.srt",
    }
    for relative in locator["artifacts"].values():
        assert (tmp_path / "storage" / relative).is_file()
        assert not relative.startswith("/")
        assert ".." not in relative


# --------------------------------------------------------------------------- #
# 6. Atomicity, idempotence, terminal-state protection
# --------------------------------------------------------------------------- #


def test_normalizing_twice_is_idempotent_and_produces_no_second_copy(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """Same document twice -> same bytes, same hash, same file set.

    The route verifies the stored hash on every read, so a non-deterministic
    rewrite would turn a healthy job into a permanent 500.
    """
    document = envelope()
    assert normalizer(JOB_ID, document) is True
    first_hash = normalizer.last.sha256
    first_artifacts = dict(normalizer.last.artifacts)
    first_files = sorted(path.name for path in results_dir(tmp_path).iterdir())

    assert normalizer(JOB_ID, document) is True
    assert normalizer.last.sha256 == first_hash
    assert normalizer.last.artifacts == first_artifacts
    assert sorted(path.name for path in results_dir(tmp_path).iterdir()) == first_files
    assert normalizer.writes == 2


def test_a_different_document_replaces_the_artifacts_atomically(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """Re-normalizing with new content replaces the files in place.

    The content genuinely changed here (so the hash must change), and the file
    *set* is unchanged: ``os.replace`` overwrites rather than accumulating a
    second copy for the same job.
    """
    assert normalizer(JOB_ID, envelope()) is True
    first_hash = normalizer.last.sha256

    changed = envelope(text="text-3", segments=[{"text": "text-3", "speaker": None}], word_segments=[])
    assert normalizer(JOB_ID, changed) is True
    assert normalizer.last.sha256 != first_hash
    assert not (results_dir(tmp_path) / RESULT_SRT_FILENAME).exists()
    assert json.loads((results_dir(tmp_path) / RESULT_JSON_FILENAME).read_bytes())["text"] == "text-3"


def test_no_temporary_file_survives_a_successful_write(
    normalizer: ResultNormalizer, tmp_path: Path
) -> None:
    """The ``.part`` files are internal; a reader must never see one."""
    assert normalizer(JOB_ID, envelope()) is True
    leftovers = [
        path.name
        for path in results_dir(tmp_path).iterdir()
        if path.name.endswith(".part") or path.name.startswith(".")
    ]
    assert leftovers == []


def test_no_temporary_file_survives_a_refused_write(tmp_path: Path) -> None:
    """A refusal must not leave a partial artifact behind either."""
    instance = ResultNormalizer(storage_root=tmp_path / "storage", default_model=MODEL)
    out_of_range = envelope(
        segments=[{"text": TEXT_1, "start": 0.0, "end": MAX_SRT_SECONDS * 2, "speaker": None}],
        word_segments=[],
    )
    assert instance(JOB_ID, out_of_range) is False
    directory = results_dir(tmp_path)
    if directory.exists():
        assert [path.name for path in directory.iterdir() if path.name.endswith(".part")] == []


def test_a_job_id_that_is_not_a_safe_path_segment_is_refused(tmp_path: Path) -> None:
    """The job id becomes a directory name, so it is validated like one."""
    instance = ResultNormalizer(storage_root=tmp_path / "storage", default_model=MODEL)
    for job_id in ("../escape", "a/b", "", ".", "..", "a\\b", "tr_\x00x"):
        with pytest.raises(ResultNormalizationError):
            instance.results_dir(job_id)


def test_a_completed_job_is_never_rewritten_by_a_late_reconcile(
    tmp_path: Path,
) -> None:
    """Terminal states are irreversible (PRD section 3).

    The recorder itself does not own the state machine - the store does - so this
    asserts the *store's* guard through the real seam the app wires: once
    ``record_result``/``set_status`` have run for a job, a later normalization of
    the same job cannot change the public result the client reads. The check is
    the store's, and it is exercised here because WP6 is where the two calls meet.
    """
    from stt_hub.server import db as store

    database = store.Database(tmp_path / "facade.sqlite3")
    database.ensure_client("client-1", "0" * 64)
    try:
        job = database.create_job(
            client_id="client-1",
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": "inputs/placeholder"}),
            model=MODEL,
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        database.set_status(job["id"], "submitting")
        database.set_status(job["id"], "processing")

        instance = ResultNormalizer(storage_root=tmp_path / "storage")
        instance.bind_model(job["id"], MODEL)
        assert instance(job["id"], envelope()) is True
        first = instance.last
        database.record_result(
            job["id"], first.locator_json(), first.sha256, first.document["schema_version"]
        )
        database.set_status(job["id"], "completed")
        recorded = database.get_job(job["id"])
        assert recorded["status"] == "completed"
        assert recorded["result_sha256"] == first.sha256

        # A late pass with different content: the artifacts are rewritten (the
        # recorder is idempotent but not a no-op), while the *job* cannot move -
        # neither its status nor its recorded locator/hash.
        late = envelope(text="late-text", segments=[{"text": "late-text", "speaker": None}], word_segments=[])
        assert instance(job["id"], late) is True
        assert instance.last.sha256 != first.sha256

        after = database.get_job(job["id"])
        assert after["status"] == "completed"
        assert after["result_sha256"] == first.sha256
        assert after["result_locator_json"] == recorded["result_locator_json"]

        # And the terminal guard itself: a cancelled job refuses a late result.
        cancelled = database.create_job(
            client_id="client-1",
            source_type="upload",
            source_locator_json=json.dumps({"rel_path": "inputs/placeholder-2"}),
            model=MODEL,
            outbox_kind="submit",
            outbox_payload_json="{}",
        )
        database.cancel_job(cancelled["id"])
        with pytest.raises(store.InvalidTransitionError):
            database.record_result(
                cancelled["id"], first.locator_json(), first.sha256, "1"
            )
    finally:
        database.close()


def test_the_normalizer_never_touches_the_store_or_the_network(
    tmp_path: Path,
) -> None:
    """The recorder is file I/O and pure computation only.

    WP5's design keeps every file and network operation out of the reconciler's
    store transactions; the recorder is on the other side of that line, so this
    asserts it holds nothing but a path (no ``Database``, no client, no socket)
    and carries no store import at all.
    """
    import inspect

    import stt_hub.result_normalizer as module

    source = inspect.getsource(module)
    assert "import socket" not in source
    assert "httpx" not in source
    assert "server import db" not in source
    assert "server.db" not in source

    instance = ResultNormalizer(storage_root=tmp_path / "storage", default_model=MODEL)
    assert not hasattr(instance, "database")
    assert not hasattr(instance, "client")


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _parse_srt_timestamp(text: str) -> float:
    """Parse ``HH:MM:SS,mmm`` into seconds, rejecting anything else.

    Written out rather than reusing the module's own formatter, so a bug in the
    formatter cannot be mirrored by the parser that is supposed to catch it.
    """
    hours_text, minutes_text, rest = text.split(":")
    seconds_text, _comma, millis_text = rest.partition(",")
    assert _comma == ",", f"timestamp {text!r} has no millisecond separator"
    assert len(hours_text) == 2 and len(minutes_text) == 2 and len(seconds_text) == 2
    assert len(millis_text) == 3
    hours = int(hours_text)
    minutes = int(minutes_text)
    seconds = int(seconds_text)
    millis = int(millis_text)
    assert 0 <= minutes < 60 and 0 <= seconds < 60 and 0 <= millis < 1000
    return hours * 3600 + minutes * 60 + seconds + millis / 1000.0
