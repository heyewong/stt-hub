"""Speaker-aware SRT formatting migrated from the V1 WhisperX service."""

from __future__ import annotations

from collections import Counter
from typing import Any, Iterable


PUNCT = set("，。！？,.!?；;")


def _run_duration(run: dict[str, Any]) -> float:
    words = run["words"]
    return float(words[-1]["end"]) - float(words[0]["start"]) if words else 0.0


def format_timestamp(value: float) -> str:
    value = max(0.0, float(value))
    hours = int(value // 3600)
    minutes = int((value % 3600) // 60)
    seconds = int(value % 60)
    milliseconds = int((value % 1) * 1000)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d},{milliseconds:03d}"


def _emit_words(word_list: list[dict[str, Any]], speaker: str | None, min_duration: float, output: list[dict[str, Any]]) -> None:
    if not word_list:
        return
    text = "".join(str(word.get("word", word.get("text", ""))) for word in word_list).strip()
    duration = float(word_list[-1]["end"]) - float(word_list[0]["start"])
    if duration >= min_duration and text:
        output.append(
            {
                "start": float(word_list[0]["start"]),
                "end": float(word_list[-1]["end"]),
                "speaker": speaker,
                "text": text,
            }
        )


def _split_words_by_duration(
    words: list[dict[str, Any]],
    speaker: str | None,
    max_duration: float,
    min_duration: float,
    output: list[dict[str, Any]],
) -> None:
    if not words:
        return
    chunk_start = 0
    chunk_t0 = float(words[0]["start"])
    for index in range(1, len(words)):
        if float(words[index]["end"]) - chunk_t0 > max_duration:
            split_at = index
            for back in range(1, min(26, index - chunk_start + 1)):
                word_text = str(words[index - back].get("word", words[index - back].get("text", ""))).strip()
                if word_text and word_text[-1] in PUNCT:
                    split_at = index - back + 1
                    break
            _emit_words(words[chunk_start:split_at], speaker, min_duration, output)
            chunk_start = split_at
            chunk_t0 = float(words[chunk_start]["start"]) if chunk_start < len(words) else float(words[index]["start"])
    _emit_words(words[chunk_start:], speaker, min_duration, output)


def make_srt_chunks(
    segments: Iterable[dict[str, Any]],
    max_duration: float = 20.0,
    min_duration: float = 0.5,
    min_speaker_switch: float = 1.5,
) -> list[dict[str, Any]]:
    """Turn aligned WhisperX segments into stable speaker-aware chunks."""
    all_words: list[dict[str, Any]] = []
    for segment in segments:
        segment_speaker = segment.get("speaker", "UNKNOWN")
        for word in segment.get("words", ()) or ():
            if word.get("start") is None or word.get("end") is None:
                continue
            all_words.append(
                {
                    "word": word.get("word", word.get("text", "")),
                    "start": float(word["start"]),
                    "end": float(word["end"]),
                    "speaker": word.get("speaker") or segment_speaker,
                }
            )
    if not all_words:
        return []

    runs: list[dict[str, Any]] = []
    for word in all_words:
        if runs and runs[-1]["speaker"] == word["speaker"]:
            runs[-1]["words"].append(word)
        else:
            runs.append({"speaker": word["speaker"], "words": [word]})

    merged: list[dict[str, Any]] = []
    for run in runs:
        if merged and _run_duration(run) < min_speaker_switch:
            merged[-1]["words"].extend(run["words"])
        else:
            merged.append({"speaker": run["speaker"], "words": list(run["words"])})

    final_runs: list[dict[str, Any]] = []
    for run in merged:
        speaker = Counter(word["speaker"] for word in run["words"]).most_common(1)[0][0]
        if final_runs and final_runs[-1]["speaker"] == speaker:
            final_runs[-1]["words"].extend(run["words"])
        else:
            final_runs.append({"speaker": speaker, "words": list(run["words"])})

    chunks: list[dict[str, Any]] = []
    for run in final_runs:
        _split_words_by_duration(run["words"], run["speaker"], max_duration, min_duration, chunks)

    output: list[dict[str, Any]] = []
    for chunk in chunks:
        content = chunk["text"].strip()
        if len(content) <= 3 and output and output[-1]["speaker"] == chunk["speaker"]:
            output[-1]["end"] = chunk["end"]
            output[-1]["text"] += content
        else:
            output.append(chunk)
    return output


def chunks_to_srt(chunks: Iterable[dict[str, Any]]) -> str:
    lines: list[str] = []
    for index, chunk in enumerate(chunks, 1):
        speaker = chunk.get("speaker") or "UNKNOWN"
        lines.append(
            f"{index}\n{format_timestamp(chunk['start'])} --> {format_timestamp(chunk['end'])}\n"
            f"{speaker}: {chunk['text']}\n"
        )
    return "\n".join(lines)


# Compatibility aliases for callers using the old naming.
fmt = format_timestamp
