# Quality and performance status — small-sample baseline (2026-12-21)

This is a dated, small-sample measurement, **not a production-quality claim**. It is
not a leaderboard, and the numbers should not be compared with results from a
different model, build, hardware, lane, request shape, or reference transcript.

## Run conditions

| | |
| --- | --- |
| Date | 2026-12-21 (Asia/Shanghai) |
| Server | deployment at `21ae7b4` |
| Worker lane | `cpu` — Apple M1 Pro / 16 GB RAM, no GPU |
| Model | `whisperx-large-v3` (faster-whisper large-v3, int8, CPU) |
| Alignment | `jonatasgrosman/wav2vec2-large-xlsr-53-chinese-zh-cn` |
| Diarization | `pyannote/speaker-diarization-community-1` (pyannote-audio 4.0.4), `diarize=true`, `min_speakers=2` |
| Request | canonical `POST /v1/transcriptions`, multipart upload, `language=zh` |
| Result shape | `schema_version=1`, `alignment_precision=segment` — segment timings only, **no word-level arrays** |

The three samples are Chinese two-speaker meeting recordings from a private archive
(15.8 min, 31.8 min, and 40.1 min; 87.65 min total). The audio and transcripts are
not distributed. The reference for each is the **Feishu Minutes (飞书妙记) SRT
output** for that recording — a machine transcript, not a human-gold reference.

One known reference defect is left unchanged: at about 11 s of the longest sample
(40.1 min) the SRT speaker label is wrong (confirmed by listening on 2026-10-13).
The measurement therefore includes that reference error.

## Results

| Sample | Audio (s) | CER content-only | CER with punctuation | Speaker global consistency | Boundary MAE (s) | RTF | Peak RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 947.0 | 0.1438 | 0.2005 | 0.9681 | 0.867 | 1.893 | 6725 |
| B | 1907.9 | 0.1470 | 0.1945 | 0.9806 | 0.702 | 1.738 | 6356 |
| C | 2404.0 | 0.1461 | 0.1935 | 0.9724 | 1.058 | 1.738 | 6766 |
| Pooled | 5259.0 | **0.1460** | **0.1952** | **0.9745** | — | **1.766** | — |

The pooled CER is character-weighted (pooled edit distance / pooled reference
characters), speaker consistency is overlap-weighted, and RTF is total processing
time / total audio (9288 s / 5259 s). It is not an equal-weight mean of the three
rows.

- **CER** follows the same definitions as the earlier PlugScribe benchmark:
  content-only removes whitespace and punctuation and lowercases; the
  with-punctuation variant keeps punctuation and format differences. The reference
  text is extracted from the Feishu Minutes SRT after removing the `speaker:`
  prefix.
- **Speaker global consistency** is the share of overlapping speech time whose
  hypothesis speaker matches the reference speaker after the best global
  one-to-one label mapping. It is **not DER**: false-alarm/missed-speech costs
  are not counted and it is not a per-segment speaker accuracy. DER is
  `not_measured` because there is no human-annotated turn reference.
- **Boundary MAE** compares each hypothesis segment end with the nearest
  reference SRT segment end. It describes segmentation granularity, not text
  accuracy.
- **Peak RSS** is the maximum resident set of the worker process tree sampled
  every 5 s. CPU lane has no VRAM metric (`gpu_memory = not_measured`). Two
  samples have 3 / 7 unlabelled segments, the third 5 (15 of 756 hypothesis
  segments total).

## What the numbers do not establish

- Only three Chinese two-speaker meetings, one machine, one build, one run each.
  No repeated runs, no GPU measurement, no other language, accent, noise, or
  speaker count.
- The reference is another machine transcript. CER measures agreement with
  Feishu Minutes, not absolute accuracy.
- These results do not exercise the v2 word-level contract (`words[]`): the
  deployed build returned `schema_version=1` and `alignment_precision=segment`.
- No production-readiness, scaling, or concurrency claim follows from a
  single-lane batch baseline.

## Reproduction notes

The host worker for these CPU-lane runs used
`STT_HUB_STALL_TIMEOUT_SECONDS=14400`. The default is 1800 s and the WhisperX
backend does not emit progress callbacks, so the 31.8 minute sample was
classified `pipeline_stalled` at 30 minutes. After raising the timeout, that
sample and the 40.1 minute sample were run to completion. The 15.8 minute
sample took 1793 s and just fitted under the default. This is an operational
configuration note, not a
model or architecture change; it also means these are not numbers from an
untouched default worker configuration.

The long-audio rerun also forced the Worker to use the canonical
`/result-artifact` upload path instead of an inline result. The same code paths
as any canonical job were used (`POST /v1/transcriptions`, `lane=cpu`,
`diarize=true`, `min_speakers=2`); no transcription stage was bypassed.

Reproduce from the run outputs (local only, not shipped): `report.json` per
sample contains the exact edit distance, character counts, timings, and RSS;
`state.json` records job ids and timestamps. A minimal request is:

```bash
curl -sS -X POST http://<nas-ip>:8188/v1/transcriptions \
  -H 'Authorization: Bearer <client-token>' \
  -H 'Idempotency-Key: benchmark-sample-a-20261221' \
  -F 'file=@sample-a.mp3' \
  -F 'model=whisperx-large-v3' \
  -F 'language=zh' \
  -F 'diarize=true' \
  -F 'min_speakers=2' \
  -F 'lane=cpu'
```

**Pass `lane=cpu` explicitly.** `lane` is a routing hint; when it is omitted the
Server uses the `gpu` lane (ADR-0007), which here is a different worker.
