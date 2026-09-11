from stt_hub.backends.srt import chunks_to_srt, make_srt_chunks


def test_speaker_chunks_merge_short_run_and_render_srt():
    segments = [
        {
            "speaker": "SPEAKER_00",
            "words": [
                {"word": "你好", "start": 0.0, "end": 0.7, "speaker": "SPEAKER_00"},
                {"word": "。", "start": 0.7, "end": 0.9, "speaker": "SPEAKER_00"},
            ],
        },
        {
            "speaker": "SPEAKER_01",
            "words": [{"word": "嗯", "start": 1.0, "end": 1.2, "speaker": "SPEAKER_01"}],
        },
        {
            "speaker": "SPEAKER_00",
            "words": [{"word": "继续", "start": 1.3, "end": 2.0, "speaker": "SPEAKER_00"}],
        },
    ]
    chunks = make_srt_chunks(segments, min_duration=0.1)
    assert len(chunks) == 1
    assert chunks[0]["speaker"] == "SPEAKER_00"
    assert chunks[0]["text"] == "你好。嗯继续"
    assert "00:00:00,000 --> 00:00:02,000" in chunks_to_srt(chunks)


def test_srt_ignores_words_without_timing():
    assert make_srt_chunks([{"words": [{"word": "unknown"}]}]) == []
