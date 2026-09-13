#!/usr/bin/env python3
"""B10 baseline metrics: compare a canonical result with a commercial transcript.

Output is **numbers only**. The commercial transcripts are the user's private
material and the canonical result is the model's output for that material, so
this tool prints counts, rates and deltas - never a character of either text, not
even in an error message. It reads the two files, reduces them to normalized
character sequences, and reports the comparison.

Definitions (printed in the output so the numbers cannot be quoted without their
measure):

* ``cer`` - Levenshtein(edit) distance over the **punctuation-and-whitespace
  stripped** reference and hypothesis, divided by the reference length. This is
  the Chinese-appropriate character error rate (中文按字).
* ``wer_whitespace`` - the same edit distance over whitespace tokens. For Chinese
  canonical output this is not a word error rate in the linguistic sense; it is
  reported because it is what a tokenizer-free WER means, and it is labelled as
  such.
* ``timeline`` - a **rough** alignment: segments are sorted by start time and
  compared pairwise by order (no optimal matching), and only pairs where both
  sides have numeric ``start``/``end`` contribute.
* ``speaker_*`` - label counts and speaker-change counts, never labels.

    python b10_benchmark.py --result result.json --reference ref.srt \
        --audio-seconds 3600 --process-seconds 2100 --label sample-a
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import statistics
import sys
import unicodedata
from pathlib import Path
from typing import Any

_TIME = re.compile(
    r"(?P<h>\d{1,2}):(?P<m>\d{2}):(?P<s>\d{2})[,.](?P<ms>\d{1,3})\s*-->\s*"
    r"(?P<h2>\d{1,2}):(?P<m2>\d{2}):(?P<s2>\d{2})[,.](?P<ms2>\d{1,3})"
)
_SPEAKER_PREFIX = re.compile(r"^\s*(?P<label>[A-Za-z][A-Za-z0-9_\- ]{0,31}?)\s*[:：]\s*")


def normalize(text: str) -> str:
    """Drop whitespace and punctuation; casefold the rest. Never returned."""
    kept = [
        char
        for char in text
        if not char.isspace() and not unicodedata.category(char).startswith("P")
    ]
    return "".join(kept).casefold()


def strip_punctuation(text: str) -> str:
    """Keep whitespace, drop punctuation - the token-level view."""
    return "".join(
        char for char in text if not unicodedata.category(char).startswith("P")
    ).casefold()


def edit_ops(reference: Any, hypothesis: Any) -> tuple[int, int, int, int]:
    """``(distance, insertions, deletions, substitutions)``.

    Uses ``rapidfuzz.distance.Levenshtein`` when available (exact, fast) and
    falls back to an exact dynamic-programming implementation otherwise, so the
    metric never depends on an optional import being present. The two inputs may
    be strings (character view) or lists (token view).
    """
    try:
        from rapidfuzz.distance import Levenshtein

        distance = int(Levenshtein.distance(reference, hypothesis))
        insertions = deletions = substitutions = 0
        for tag, source_start, source_end, destination_start, destination_end in Levenshtein.opcodes(
            reference, hypothesis
        ):
            if tag == "replace":
                substitutions += max(source_end - source_start, destination_end - destination_start)
            elif tag == "insert":
                insertions += destination_end - destination_start
            elif tag == "delete":
                deletions += source_end - source_start
        return distance, insertions, deletions, substitutions
    except Exception:
        pass
    if not reference:
        return len(hypothesis), len(hypothesis), 0, 0
    previous = list(range(len(hypothesis) + 1))
    for i, ref_item in enumerate(reference, 1):
        current = [i] + [0] * len(hypothesis)
        for j, hyp_item in enumerate(hypothesis, 1):
            current[j] = min(
                previous[j] + 1,
                current[j - 1] + 1,
                previous[j - 1] + (ref_item != hyp_item),
            )
        previous = current
    return previous[-1], -1, -1, -1


def parse_timestamp(match: re.Match[str]) -> tuple[float, float]:
    def seconds(h: str, m: str, s: str, ms: str) -> float:
        return int(h) * 3600 + int(m) * 60 + int(s) + int(ms.ljust(3, "0")) / 1000.0

    return (
        seconds(match["h"], match["m"], match["s"], match["ms"]),
        seconds(match["h2"], match["m2"], match["s2"], match["ms2"]),
    )


def parse_reference(path: Path) -> tuple[str, list[dict[str, Any]]]:
    """``(text, segments)`` from a commercial ``.srt`` or ``.txt`` transcript."""
    raw = path.read_text(encoding="utf-8", errors="replace")
    segments: list[dict[str, Any]] = []
    text_parts: list[str] = []
    if path.suffix.lower() == ".srt":
        for block in re.split(r"\r?\n\r?\n", raw):
            lines = [line for line in block.splitlines() if line.strip()]
            if not lines:
                continue
            timing = next((_TIME.search(line) for line in lines if _TIME.search(line)), None)
            payload = [
                line for line in lines if not _TIME.search(line) and not line.strip().isdigit()
            ]
            body = " ".join(payload).strip()
            label = None
            prefix = _SPEAKER_PREFIX.match(body)
            if prefix:
                label = prefix.group("label").strip()
                body = body[prefix.end() :].strip()
            if timing is not None:
                start, end = parse_timestamp(timing)
                segments.append({"start": start, "end": end, "speaker": label})
            text_parts.append(body)
    else:
        for line in raw.splitlines():
            body = line.strip()
            if not body:
                continue
            label = None
            prefix = _SPEAKER_PREFIX.match(body)
            if prefix:
                label = prefix.group("label").strip()
                body = body[prefix.end() :].strip()
            if label is not None:
                segments.append({"start": None, "end": None, "speaker": label})
            text_parts.append(body)
    return "\n".join(text_parts), segments


def speaker_stats(labels: list[str | None]) -> dict[str, Any]:
    present = [label for label in labels if isinstance(label, str) and label]
    changes = sum(
        1 for previous, current in zip(present, present[1:]) if previous != current
    )
    return {
        "labels_distinct": len(set(present)),
        "labelled_entries": len(present),
        "entries": len(labels),
        "speaker_changes": changes,
    }


def timeline_stats(
    result_segments: list[dict[str, Any]], reference_segments: list[dict[str, Any]]
) -> dict[str, Any]:
    """A **rough** timeline comparison that survives different segmentation.

    The commercial transcript splits into ~5 s subtitle cues while WhisperX emits
    long utterances, so pairing segments one-to-one by index measures the
    segmentation difference, not the timeline agreement. Instead this compares
    *boundaries*: every boundary on one side is matched to the nearest boundary on
    the other, which is well defined whatever the segment counts are.
    """
    usable = [
        segment
        for segment in result_segments
        if isinstance(segment.get("start"), (int, float))
        and isinstance(segment.get("end"), (int, float))
    ]
    reference = [
        segment
        for segment in reference_segments
        if isinstance(segment.get("start"), (int, float))
        and isinstance(segment.get("end"), (int, float))
    ]
    if not usable or not reference:
        return {"matched_pairs": 0, "reason": "one side has no timed segments"}
    usable.sort(key=lambda item: item["start"])
    reference.sort(key=lambda item: item["start"])

    result_boundaries = sorted(
        [float(item["start"]) for item in usable] + [float(item["end"]) for item in usable]
    )
    reference_boundaries = sorted(
        [float(item["start"]) for item in reference] + [float(item["end"]) for item in reference]
    )

    def nearest(boundary: float, pool: list[float]) -> float:
        import bisect

        index = bisect.bisect_left(pool, boundary)
        candidates = pool[max(0, index - 1) : index + 1]
        return min(abs(boundary - value) for value in candidates)

    result_to_reference = [nearest(value, reference_boundaries) for value in result_boundaries]
    reference_to_result = [nearest(value, result_boundaries) for value in reference_boundaries]

    def summary(values: list[float]) -> dict[str, Any]:
        ordered = sorted(values)
        return {
            "count": len(values),
            "mean_s": round(statistics.fmean(values), 3),
            "median_s": round(statistics.median(values), 3),
            "p90_s": round(ordered[min(len(ordered) - 1, int(0.9 * len(ordered)))], 3),
            "max_s": round(ordered[-1], 3),
            "frac_within_1s": round(sum(1 for v in values if v <= 1.0) / len(values), 4),
            "frac_within_2s": round(sum(1 for v in values if v <= 2.0) / len(values), 4),
        }

    return {
        "method": "nearest-boundary distance (robust to different segmentation)",
        "result_segments_with_timing": len(usable),
        "reference_segments_with_timing": len(reference),
        "segment_count_delta": len(usable) - len(reference),
        "result_first_start_s": round(float(usable[0]["start"]), 3),
        "reference_first_start_s": round(float(reference[0]["start"]), 3),
        "result_last_end_s": round(float(usable[-1]["end"]), 3),
        "reference_last_end_s": round(float(reference[-1]["end"]), 3),
        "result_boundary_to_nearest_reference": summary(result_to_reference),
        "reference_boundary_to_nearest_result": summary(reference_to_result),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--result", required=True, help="canonical result JSON")
    parser.add_argument("--reference", required=True, help="commercial .srt or .txt")
    parser.add_argument("--label", default="sample")
    parser.add_argument("--audio-seconds", type=float, default=None)
    parser.add_argument("--process-seconds", type=float, default=None)
    args = parser.parse_args(argv)

    result_bytes = Path(args.result).read_bytes()
    reference_bytes = Path(args.reference).read_bytes()
    document = json.loads(result_bytes)
    reference_text, reference_segments = parse_reference(Path(args.reference))

    hypothesis_text = str(document.get("text", ""))
    reference_normalized = normalize(reference_text)
    hypothesis_normalized = normalize(hypothesis_text)
    distance, insertions, deletions, substitutions = edit_ops(
        reference_normalized, hypothesis_normalized
    )
    reference_length = max(1, len(reference_normalized))

    # Token view: punctuation dropped, whitespace kept. For Chinese this is not a
    # linguistic word error rate (there is no segmenter here) - it is labelled as
    # such in the output instead of being presented as a WER.
    reference_tokens = strip_punctuation(reference_text).split()
    hypothesis_tokens = strip_punctuation(hypothesis_text).split()
    token_distance, token_insertions, token_deletions, token_substitutions = edit_ops(
        reference_tokens, hypothesis_tokens
    )
    reference_token_count = max(1, len(reference_tokens))

    result_segments = [s for s in document.get("segments", []) if isinstance(s, dict)]
    reference_speakers = speaker_stats([s.get("speaker") for s in reference_segments])
    result_speakers = speaker_stats([s.get("speaker") for s in result_segments])
    summary: dict[str, Any] = {
        "label": args.label,
        "result_sha256": hashlib.sha256(result_bytes).hexdigest(),
        "reference_sha256": hashlib.sha256(reference_bytes).hexdigest(),
        "result_backend": document.get("backend"),
        "result_model": document.get("model"),
        "result_language": document.get("language"),
        "result_alignment_precision": document.get("alignment_precision"),
        "reference_chars_normalized": len(reference_normalized),
        "hypothesis_chars_normalized": len(hypothesis_normalized),
        "edit_distance_chars": distance,
        "insertions": insertions,
        "deletions": deletions,
        "substitutions": substitutions,
        "cer": round(distance / reference_length, 4),
        "wer_whitespace": round(token_distance / reference_token_count, 4),
        "reference_whitespace_tokens": len(reference_tokens),
        "hypothesis_whitespace_tokens": len(hypothesis_tokens),
        "wer_token_edit_ops": {
            "insertions": token_insertions,
            "deletions": token_deletions,
            "substitutions": token_substitutions,
        },
        "wer_definition": (
            "whitespace-token edit distance / reference whitespace tokens; for "
            "Chinese this is NOT a linguistic word error rate (no segmenter), "
            "the primary metric is `cer` (中文按字)"
        ),
        "result_segments": len(result_segments),
        "reference_segments": len(reference_segments),
        "result_speakers": result_speakers,
        "reference_speakers": reference_speakers,
        "speaker_comparison": (
            "comparable"
            if reference_speakers["labelled_entries"] > 0
            else "not_available_reference_has_no_speaker_labels"
        ),
        "timeline": timeline_stats(result_segments, reference_segments),
    }
    if args.audio_seconds:
        summary["audio_seconds"] = round(float(args.audio_seconds), 1)
        if args.process_seconds:
            summary["process_seconds"] = round(float(args.process_seconds), 1)
            summary["process_over_audio"] = round(
                float(args.process_seconds) / float(args.audio_seconds), 3
            )
    elif args.process_seconds:
        summary["process_seconds"] = round(float(args.process_seconds), 1)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
