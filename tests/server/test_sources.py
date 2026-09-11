"""Unit tests for the upload source adapter (WP2 part 2, A04).

Scope: ``stt_hub.source_adapters.store_upload`` and ``safe_suffix`` - the
streaming copy, the byte limit, the empty-input rejection, the atomic commit and
the "no client-controlled path" rule.

No network, no database and no real audio: every payload is a short invented
byte string and every temporary file lives in ``tmp_path``. The fake stream
below is a stand-in for Starlette's spooled ``UploadFile.file``; it exists so a
test can assert *how* the adapter reads (bounded chunks, never ``read()`` with
no size) without depending on framework internals.
"""

from __future__ import annotations

import hashlib
import io
import os
import stat
from pathlib import Path

import pytest

from stt_hub import source_adapters
from stt_hub.source_adapters import (
    CHUNK_SIZE,
    InvalidSourceError,
    PayloadTooLargeError,
    StorageWriteError,
    UnsafeSuffixError,
    safe_suffix,
    store_upload,
)

JOB_ID = "tr_" + "a" * 32
PAYLOAD = b"RIFF-placeholder-audio-bytes" * 100


# --------------------------------------------------------------------------- #
# Test doubles
# --------------------------------------------------------------------------- #


class RecordingStream:
    """A readable stream that records the size of every ``read`` call.

    ``read(-1)`` (or any request larger than :data:`CHUNK_SIZE`) is recorded as
    an unbounded read, which is what the streaming assertions look for: an
    adapter that buffers a whole upload in memory would call it that way.
    """

    def __init__(self, payload: bytes) -> None:
        self._payload = payload
        self._offset = 0
        self.read_sizes: list[int] = []

    def read(self, size: int = -1) -> bytes:
        self.read_sizes.append(size)
        if size is None or size < 0:
            chunk = self._payload[self._offset :]
        else:
            chunk = self._payload[self._offset : self._offset + size]
        self._offset += len(chunk)
        return chunk

    @property
    def unbounded_reads(self) -> int:
        return sum(1 for size in self.read_sizes if size is None or size < 0)


class FailingStream:
    """A stream that raises ``OSError`` partway through, like a broken disk."""

    def __init__(self, payload: bytes, *, fail_after: int) -> None:
        self._payload = payload
        self._fail_after = fail_after
        self._served = 0

    def read(self, size: int = -1) -> bytes:
        if self._served >= self._fail_after:
            raise OSError(5, "input/output error")
        chunk = self._payload[self._served : self._served + size]
        self._served += len(chunk)
        return chunk


def _tmp_dir(storage_root: Path) -> Path:
    return storage_root / "tmp"


def _tmp_files(storage_root: Path) -> list[Path]:
    directory = _tmp_dir(storage_root)
    return sorted(directory.iterdir()) if directory.is_dir() else []


def _all_files(root: Path) -> list[Path]:
    return sorted(path for path in root.rglob("*") if path.is_file())


# --------------------------------------------------------------------------- #
# Streaming copy and digest
# --------------------------------------------------------------------------- #


def test_store_upload_writes_the_bytes_and_hashes_them(tmp_path: Path) -> None:
    stream = RecordingStream(PAYLOAD)
    result = store_upload(
        stream,
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=10_000,
        filename="sample.wav",
    )

    assert result.size_bytes == len(PAYLOAD)
    assert result.sha256 == hashlib.sha256(PAYLOAD).hexdigest()
    assert result.safe_suffix == ".wav"
    assert result.relative_path == f"inputs/{JOB_ID}/source.wav"
    assert (tmp_path / result.relative_path).read_bytes() == PAYLOAD


def test_store_upload_streams_in_bounded_chunks(tmp_path: Path) -> None:
    """The adapter must never ask for the whole upload at once."""
    stream = RecordingStream(PAYLOAD)
    store_upload(
        stream,
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=10_000,
        filename="sample.wav",
    )
    assert stream.unbounded_reads == 0
    assert set(stream.read_sizes) == {CHUNK_SIZE}


def test_store_upload_is_chunk_size_agnostic_for_large_inputs(tmp_path: Path) -> None:
    """A payload spanning several chunks is reassembled exactly."""
    payload = os.urandom(CHUNK_SIZE * 3 + 17)
    result = store_upload(
        RecordingStream(payload),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=len(payload) + 1,
        filename="clip.flac",
    )
    assert result.size_bytes == len(payload)
    assert result.sha256 == hashlib.sha256(payload).hexdigest()
    assert (tmp_path / result.relative_path).read_bytes() == payload


def test_store_upload_accepts_an_iterable_of_chunks(tmp_path: Path) -> None:
    """A non-file source (an iterator of bytes) is equally acceptable."""
    chunks = [b"part-one", b"part-two"]
    result = store_upload(
        iter(chunks),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=100,
        filename="clip.mp3",
    )
    assert (tmp_path / result.relative_path).read_bytes() == b"".join(chunks)
    assert result.sha256 == hashlib.sha256(b"".join(chunks)).hexdigest()


def test_store_upload_accepts_a_file_object(tmp_path: Path) -> None:
    source = tmp_path / "incoming.bin"
    source.write_bytes(PAYLOAD)
    with open(source, "rb") as handle:
        result = store_upload(
            handle,
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=10_000,
            filename="incoming.bin",
        )
    assert result.size_bytes == len(PAYLOAD)


# --------------------------------------------------------------------------- #
# Size limit
# --------------------------------------------------------------------------- #


def test_upload_exceeding_the_limit_raises_payload_too_large(tmp_path: Path) -> None:
    with pytest.raises(PayloadTooLargeError):
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=len(PAYLOAD) - 1,
            filename="sample.wav",
        )


def test_upload_at_exactly_the_limit_is_accepted(tmp_path: Path) -> None:
    result = store_upload(
        RecordingStream(PAYLOAD),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=len(PAYLOAD),
        filename="sample.wav",
    )
    assert result.size_bytes == len(PAYLOAD)


def test_oversized_upload_stops_reading_at_the_limit(tmp_path: Path) -> None:
    """The limit is enforced on the running count, not after the whole body."""
    payload = b"x" * (CHUNK_SIZE * 4)
    stream = RecordingStream(payload)
    with pytest.raises(PayloadTooLargeError):
        store_upload(
            stream,
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=CHUNK_SIZE,
            filename="sample.wav",
        )
    # Two chunks at most: the one that fits and the one that crossed the limit.
    assert len(stream.read_sizes) <= 2


def test_oversized_upload_leaves_no_temporary_file(tmp_path: Path) -> None:
    with pytest.raises(PayloadTooLargeError):
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=10,
            filename="sample.wav",
        )
    assert _tmp_files(tmp_path) == []


def test_oversized_upload_creates_no_input_file(tmp_path: Path) -> None:
    with pytest.raises(PayloadTooLargeError):
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=10,
            filename="sample.wav",
        )
    assert not (tmp_path / "inputs" / JOB_ID / "source.wav").exists()


# --------------------------------------------------------------------------- #
# Empty input
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("payload", [b"", iter([])])
def test_empty_upload_is_rejected(tmp_path: Path, payload: object) -> None:
    with pytest.raises(InvalidSourceError):
        store_upload(
            payload,
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=1000,
            filename="empty.wav",
        )


def test_empty_upload_leaves_no_temporary_file(tmp_path: Path) -> None:
    with pytest.raises(InvalidSourceError):
        store_upload(
            b"",
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=1000,
            filename="empty.wav",
        )
    assert _tmp_files(tmp_path) == []


# --------------------------------------------------------------------------- #
# Safe suffix
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "filename,expected",
    [
        ("sample.wav", ".wav"),
        ("SAMPLE.WAV", ""),  # uppercase extension is not preserved
        ("clip.mp3", ".mp3"),
        ("voice.m4a", ".m4a"),
        ("a.flac", ".flac"),
        ("track.opus", ".opus"),
        ("weird.a1", ".a1"),
        ("dots.tar.gz", ".gz"),
        (".hidden", ".hidden"),  # one dot: "hidden" is the extension
        ("file.", ""),
        ("file", ""),
        ("", ""),
        (None, ""),
        (123, ""),
    ],
)
def test_safe_suffix_accepts_only_lowercase_alphanumeric(
    filename: object, expected: str
) -> None:
    assert safe_suffix(filename) == expected


@pytest.mark.parametrize(
    "filename",
    [
        "evil.wav/..",
        "nul\x00.wav",
        "extremelylongextension.wavwavwav",
        "x." + "a" * 9,
        "SHOUT.WAV",
    ],
)
def test_unsafe_filenames_never_produce_a_suffix(filename: str) -> None:
    assert safe_suffix(filename) == ""


@pytest.mark.parametrize(
    "filename,expected",
    [
        # The extension is still the last dot-segment, so a traversal path can
        # contribute an extension but never a directory component. The stored
        # path is always ``inputs/<job_id>/source<expected>``.
        ("../../x.wav", ".wav"),
        ("..\\..\\x.wav", ".wav"),
        ("/etc/passwd.wav", ".wav"),
        ("a/b/c.wav", ".wav"),
    ],
)
def test_path_shaped_filenames_contribute_at_most_an_extension(
    filename: str, expected: str
) -> None:
    assert safe_suffix(filename) == expected


@pytest.mark.parametrize(
    "filename,expected",
    [
        # Only the *extension* is taken, so punctuation and spaces elsewhere in
        # the name are irrelevant: they cannot reach the stored path because no
        # other part of the name does.
        ("with space.wav", ".wav"),
        ("tab\t.wav", ".wav"),
        ("newline\n.wav", ".wav"),
        ("quote'.wav", ".wav"),
        ("semi;.wav", ".wav"),
        ("..\u00e9\u00e9.wav", ".wav"),
    ],
)
def test_punctuation_outside_the_extension_is_irrelevant(
    filename: str, expected: str
) -> None:
    assert safe_suffix(filename) == expected


def test_suffix_once_more_than_eight_characters_is_dropped(tmp_path: Path) -> None:
    result = store_upload(
        RecordingStream(b"data"),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=100,
        filename="recording.waverington",
    )
    assert result.safe_suffix == ""
    assert result.relative_path == f"inputs/{JOB_ID}/source"


def test_eight_character_suffix_is_kept(tmp_path: Path) -> None:
    result = store_upload(
        RecordingStream(b"data"),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=100,
        filename="recording.abcdefgh",
    )
    assert result.safe_suffix == ".abcdefgh"


@pytest.mark.parametrize(
    "filename",
    ["../../x.wav", "..\\..\\x.wav", "/etc/passwd.wav", "a/b/c.wav"],
)
def test_uploaded_filename_never_reaches_the_disk_path(
    tmp_path: Path, filename: str
) -> None:
    """A traversal-shaped name can contribute at most an extension."""
    result = store_upload(
        RecordingStream(PAYLOAD),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=10_000,
        filename=filename,
    )
    assert result.relative_path == f"inputs/{JOB_ID}/source.wav"
    assert ".." not in result.relative_path
    assert result.relative_path.count("/") == 2
    stored = [path.name for path in (tmp_path / "inputs" / JOB_ID).iterdir()]
    assert stored == ["source.wav"]


def test_a_name_whose_last_segment_is_dots_stores_without_a_suffix(
    tmp_path: Path,
) -> None:
    result = store_upload(
        RecordingStream(PAYLOAD),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=10_000,
        filename="evil.wav/..",
    )
    assert result.safe_suffix == ""
    assert result.relative_path == f"inputs/{JOB_ID}/source"


def test_no_file_outside_the_job_directory_is_created(tmp_path: Path) -> None:
    store_upload(
        RecordingStream(PAYLOAD),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=10_000,
        filename="../../../outside.wav",
    )
    created = sorted(str(path.relative_to(tmp_path)) for path in _all_files(tmp_path))
    assert created == [f"inputs/{JOB_ID}/source.wav"]


def test_original_filename_is_absent_from_every_created_path(tmp_path: Path) -> None:
    marker = "PRIVATE-RECORDING-NAME"
    store_upload(
        RecordingStream(PAYLOAD),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=10_000,
        filename=f"{marker}.wav",
    )
    for path in tmp_path.rglob("*"):
        assert marker not in str(path)


def test_locator_document_has_no_absolute_path(tmp_path: Path) -> None:
    result = store_upload(
        RecordingStream(PAYLOAD),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=10_000,
        filename="sample.wav",
    )
    locator = result.locator()
    assert locator["rel_path"] == result.relative_path
    assert not locator["rel_path"].startswith("/")
    assert str(tmp_path) not in str(locator)


# --------------------------------------------------------------------------- #
# Atomicity and cleanup
# --------------------------------------------------------------------------- #


def test_commit_is_atomic_and_tmp_is_clean_on_success(tmp_path: Path) -> None:
    result = store_upload(
        RecordingStream(PAYLOAD),
        storage_root=tmp_path,
        job_id=JOB_ID,
        max_bytes=10_000,
        filename="sample.wav",
    )
    assert (tmp_path / result.relative_path).is_file()
    assert _tmp_files(tmp_path) == []


def test_stream_failure_leaves_no_input_and_no_temporary_file(tmp_path: Path) -> None:
    """A read error mid-copy must not leave a partial input file behind."""
    stream = FailingStream(PAYLOAD, fail_after=8)
    with pytest.raises(StorageWriteError):
        store_upload(
            stream,
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=10_000,
            filename="sample.wav",
        )
    assert _tmp_files(tmp_path) == []
    assert not (tmp_path / "inputs" / JOB_ID / "source.wav").exists()


def test_commit_failure_removes_the_temporary_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If the atomic rename fails, neither the part file nor a target exists."""

    def failing_replace(src: object, dst: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(source_adapters.os, "replace", failing_replace)
    with pytest.raises(StorageWriteError):
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=10_000,
            filename="sample.wav",
        )
    assert _tmp_files(tmp_path) == []
    assert _all_files(tmp_path) == []


def test_partial_write_failure_removes_the_temporary_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write error (full disk) is reported as a storage failure, tmp clean."""
    real_open = io.open

    class ExplodingHandle:
        def __init__(self, handle: object) -> None:
            self._handle = handle

        def write(self, data: bytes) -> int:
            raise OSError(28, "No space left on device")

        def flush(self) -> None:  # pragma: no cover - never reached
            return None

        def fileno(self) -> int:
            return self._handle.fileno()  # type: ignore[attr-defined]

        def close(self) -> None:
            self._handle.close()  # type: ignore[attr-defined]

    def exploding_open(path: object, mode: str = "r", *args: object, **kwargs: object):
        return ExplodingHandle(real_open(path, mode, *args, **kwargs))

    monkeypatch.setattr(source_adapters, "open", exploding_open, raising=False)
    with pytest.raises(StorageWriteError):
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=10_000,
            filename="sample.wav",
        )
    assert _tmp_files(tmp_path) == []
    assert _all_files(tmp_path) == []


def test_zero_byte_input_leaves_no_trace_anywhere(tmp_path: Path) -> None:
    with pytest.raises(InvalidSourceError):
        store_upload(
            b"",
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=1000,
            filename="sample.wav",
        )
    assert _all_files(tmp_path) == []
    assert _tmp_files(tmp_path) == []


# --------------------------------------------------------------------------- #
# Unwritable storage
# --------------------------------------------------------------------------- #


def test_unwritable_storage_root_is_a_storage_write_error(tmp_path: Path) -> None:
    if os.geteuid() == 0:  # pragma: no cover - root ignores the mode bits
        pytest.skip("running as root: directory permissions are not enforced")
    root = tmp_path / "locked"
    root.mkdir()
    root.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        with pytest.raises(StorageWriteError):
            store_upload(
                RecordingStream(PAYLOAD),
                storage_root=root,
                job_id=JOB_ID,
                max_bytes=10_000,
                filename="sample.wav",
            )
    finally:
        root.chmod(stat.S_IRWXU)


def test_read_only_inputs_directory_is_a_storage_write_error(tmp_path: Path) -> None:
    if os.geteuid() == 0:  # pragma: no cover - root ignores the mode bits
        pytest.skip("running as root: directory permissions are not enforced")
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    inputs.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        with pytest.raises(StorageWriteError):
            store_upload(
                RecordingStream(PAYLOAD),
                storage_root=tmp_path,
                job_id=JOB_ID,
                max_bytes=10_000,
                filename="sample.wav",
            )
    finally:
        inputs.chmod(stat.S_IRWXU)


def test_a_regular_file_where_tmp_belongs_is_a_storage_write_error(tmp_path: Path) -> None:
    (tmp_path / "tmp").write_bytes(b"not a directory")
    with pytest.raises(StorageWriteError):
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=10_000,
            filename="sample.wav",
        )


def test_storage_error_message_never_names_a_path(tmp_path: Path) -> None:
    """A filesystem path is operator-sensitive and must not leak (A15)."""
    root = tmp_path / "unwritable-root"
    root.write_bytes(b"not a directory")
    with pytest.raises(StorageWriteError) as excinfo:
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=root,
            job_id=JOB_ID,
            max_bytes=10_000,
            filename="sample.wav",
        )
    message = str(excinfo.value)
    assert str(root) not in message
    assert str(tmp_path) not in message


# --------------------------------------------------------------------------- #
# Argument validation
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "job_id", ["", "../escape", "a/b", "back\\slash", ".", "..", "has space"]
)
def test_unsafe_job_id_is_rejected(tmp_path: Path, job_id: str) -> None:
    with pytest.raises(ValueError):
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=tmp_path,
            job_id=job_id,
            max_bytes=10_000,
            filename="sample.wav",
        )


@pytest.mark.parametrize("max_bytes", [0, -1, True, 1.5, "100"])
def test_invalid_max_bytes_is_rejected(tmp_path: Path, max_bytes: object) -> None:
    with pytest.raises(ValueError):
        store_upload(
            RecordingStream(PAYLOAD),
            storage_root=tmp_path,
            job_id=JOB_ID,
            max_bytes=max_bytes,  # type: ignore[arg-type]
            filename="sample.wav",
        )


def test_upload_result_rejects_an_absolute_relative_path() -> None:
    with pytest.raises(ValueError):
        source_adapters.UploadResult(
            relative_path="/tmp/source.wav", size_bytes=1, sha256="a" * 64, safe_suffix=".wav"
        )


def test_apply_filename_rejects_a_path_shaped_name() -> None:
    result = source_adapters.UploadResult(
        relative_path="inputs/x/source.wav",
        size_bytes=1,
        sha256="a" * 64,
        safe_suffix=".wav",
    )
    assert result.apply_filename("base") == "base.wav"
    for bad in ("../base", "dir/base", "base\\x", ""):
        with pytest.raises(UnsafeSuffixError):
            result.apply_filename(bad)


def test_safe_suffix_error_alias_is_the_same_exception() -> None:
    assert source_adapters.SafeSuffixError is UnsafeSuffixError


def test_module_has_no_network_imports() -> None:
    """WP2 implements the upload channel only: no URL/SSRF logic, no HTTP client."""
    source = Path(source_adapters.__file__).read_text(encoding="utf-8")
    for forbidden in ("urllib", "http.client", "requests", "httpx", "socket"):
        assert f"import {forbidden}" not in source
