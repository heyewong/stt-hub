"""Input source adapters (PRD sections 4.2/4.4 and 5, A04).

This work package implements the **upload** channel only. The URL and Garage
object channels are WP3 and live in this same module: the execution plan treats
the source adapter as one unit, and keeping ``upload`` here from the start means
WP3 *extends* a module instead of rewriting one (the reasoning is recorded in
``docs/evidence/m1/wp2.md``).

Guarantees implemented here:

* **Streaming.** Bytes are read from the client in fixed-size chunks, hashed
  (SHA-256) and written to ``<storage_root>/tmp/<uuid>.part`` as they arrive. No
  adapter ever calls ``read()`` without a size, so a multi-gigabyte upload never
  becomes a multi-gigabyte in-memory buffer.
* **Limit.** The moment the running byte count would exceed ``max_bytes`` the
  copy stops, the partial file is removed and :class:`PayloadTooLargeError` is
  raised. The remaining request body is *not* drained: the client is told 413 and
  the connection is closed.
* **Atomicity.** A successful upload is moved into place with :func:`os.replace`
  (atomic within one filesystem), so a reader can never observe a half-written
  input file. The final path is derived from the *facade-generated* job id.
* **No client-controlled paths.** The original filename decides nothing but
  ``safe_suffix``; the uploaded name never reaches the filesystem. Uploads with
  ``../../x.wav``, ``a/b/c.WAV``, control characters or an absurd extension are
  stored as ``.../source<safe_suffix>`` exactly like a clean name.
* **Cleanup.** Every failure path removes the temporary file, so ``tmp/`` is
  empty after any unsuccessful call.

What this module deliberately does **not** do:

* no database access and no store lock - :func:`store_upload` is called from the
  HTTP layer *between* store transactions, never inside one (WP2 invariant: no
  file I/O while a store transaction is open);
* no network I/O of any kind. There is no URL fetching, no redirect handling and
  no SSRF surface here; that belongs to WP3.
"""

from __future__ import annotations

import hashlib
import os
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Iterator

__all__ = [
    "CHUNK_SIZE",
    "MAX_SUFFIX_CHARS",
    "TMP_DIRNAME",
    "INPUTS_DIRNAME",
    "MAX_SUFFIX_LENGTH",
    "SafeSuffixError",
    "SourceError",
    "PayloadTooLargeError",
    "InvalidSourceError",
    "UnsafeSuffixError",
    "StorageWriteError",
    "UploadResult",
    "read_chunks",
    "safe_suffix",
    "store_upload",
]

#: Read size for streaming copies: 64 KiB keeps syscall overhead negligible
#: while staying small enough that an aborted transfer holds almost nothing.
CHUNK_SIZE = 64 * 1024

#: Directory (under the storage root) holding in-progress uploads.
TMP_DIRNAME = "tmp"

#: Directory (under the storage root) holding committed inputs.
INPUTS_DIRNAME = "inputs"

#: Longest suffix this adapter will preserve. Four characters covers every
#: audio container M1 accepts (``.wav``, ``.mp3``, ``.m4a``, ``.flac``, ...);
#: the limit exists so a client-supplied name cannot lengthen the stored path
#: without bound.
MAX_SUFFIX_LENGTH = 8

#: Alias kept for readability in tests: the same bound, named for its unit.
MAX_SUFFIX_CHARS = MAX_SUFFIX_LENGTH

#: Suffix characters: lowercase ASCII letters and digits only.
_SUFFIX_RE = re.compile(r"^[a-z0-9]{1,8}$")

#: Characters that may appear *inside* an extension on the wire. ``.tar.gz``
#: style names are not extensions; only the last dot segment is considered.
_SUFFIX_ALPHABET = frozenset("abcdefghijklmnopqrstuvwxyz0123456789")


class SourceError(Exception):
    """Base class for source adapter failures (mapped to a public error)."""


class PayloadTooLargeError(SourceError):
    """The input exceeded ``max_bytes``; public ``413 payload_too_large``."""


class InvalidSourceError(SourceError):
    """The input is unusable (empty upload); public ``400 invalid_request``."""


class StorageWriteError(SourceError):
    """The storage root could not be written; public ``507 storage_full``."""


class UnsafeSuffixError(SourceError):
    """A caller asked to apply a filename that is not safe.

    Only raised by :meth:`UploadResult.apply_filename`; :func:`store_upload`
    itself never raises it, because an unsafe name is *not* an error there - it
    simply yields an empty suffix and a content-addressed input path.
    """


#: Backwards/forwards-compatible alias. ``SafeSuffixError`` is the name used in
#: some WP3 notes; both spellings refer to the same failure.
SafeSuffixError = UnsafeSuffixError


@dataclass(frozen=True)
class UploadResult:
    """Outcome of a stored upload.

    ``relative_path`` is always a POSIX-style path *relative to the storage
    root* (``inputs/<job_id>/source.wav``). It is the value later recorded in
    ``jobs.source_locator_json``; an absolute path or an original filename is
    never part of it.
    """

    relative_path: str
    size_bytes: int
    sha256: str
    safe_suffix: str

    def __post_init__(self) -> None:
        if self.relative_path.startswith("/") or "\\" in self.relative_path:
            raise ValueError("relative_path must be a relative POSIX path")
        if self.size_bytes < 0:
            raise ValueError("size_bytes must not be negative")
        if len(self.sha256) != 64:
            raise ValueError("sha256 must be a 64-character hex digest")

    @property
    def absolute_path(self) -> Path:
        """The path of the committed input, for callers that already hold the root."""
        return Path(self.relative_path)

    def locator(self) -> dict[str, Any]:
        """Locator document stored in ``jobs.source_locator_json``.

        A relative path plus the digest: no absolute path, no host, no bucket
        credential and no client-supplied name.
        """
        return {
            "rel_path": self.relative_path,
            "size_bytes": self.size_bytes,
            "sha256": self.sha256,
        }

    def apply_filename(self, filename: str) -> str:
        """Return ``filename`` extended with :attr:`safe_suffix`.

        Kept for callers that need a *display* name (for example a derived
        artifact name). It raises :class:`UnsafeSuffixError` for a filename that
        would escape a directory - this helper writes nothing to disk, so the
        check is about the caller's later use of the result.
        """
        if not isinstance(filename, str) or not filename:
            raise UnsafeSuffixError("filename must be a non-empty string")
        if (
            filename in (".", "..")
            or "/" in filename
            or "\\" in filename
            or "\x00" in filename
            or os.path.isabs(filename)
        ):
            raise UnsafeSuffixError("filename must not contain a path")
        return filename if not self.safe_suffix else filename + self.safe_suffix


def safe_suffix(filename: Any) -> str:
    """Return the safe extension of a client-supplied ``filename``.

    The rule is intentionally strict and total: the result is either the empty
    string or ``"." + 1..8 lowercase alphanumerics``. Everything else - a missing
    name, a non-string, an empty extension, an extension with uppercase or
    punctuation, an over-long extension, a name that is only dots - yields the
    empty string. Callers therefore never need to re-validate the return value.

    Path separators are irrelevant here *by construction*: only the segment after
    the last ``.`` is examined, so ``../../x.wav`` and ``a/b/c.WAV`` and
    ``evil.wav/..`` can produce at most a suffix, never a path.
    """
    if not isinstance(filename, str) or not filename:
        return ""
    if "\x00" in filename:
        return ""
    base = filename.rsplit("/", 1)[-1].rsplit("\\", 1)[-1]
    if "." not in base:
        return ""
    extension = base.rsplit(".", 1)[-1]
    if not extension or len(extension) > MAX_SUFFIX_LENGTH:
        return ""
    if any(char not in _SUFFIX_ALPHABET for char in extension):
        return ""
    if not _SUFFIX_RE.match(extension):
        return ""
    return "." + extension


def read_chunks(stream: Any, size: int = CHUNK_SIZE) -> Iterator[bytes]:
    """Yield ``stream`` in ``size``-byte chunks.

    Accepts anything with a blocking ``read(size)`` (a SpooledTemporaryFile, a
    plain file object, ``io.BytesIO``) or any iterable/async-free iterator of
    ``bytes``. The adapter only ever asks for a bounded size, which is what makes
    the copy streaming rather than buffering.
    """
    if size < 1:
        raise ValueError("chunk size must be positive")

    read = getattr(stream, "read", None)
    if callable(read):
        while True:
            chunk = read(size)
            if not chunk:
                return
            if isinstance(chunk, str):
                raise InvalidSourceError("source stream must yield bytes")
            yield chunk
        return

    if isinstance(stream, Iterable):
        for chunk in stream:
            if not chunk:
                continue
            if isinstance(chunk, str):
                raise InvalidSourceError("source stream must yield bytes")
            yield chunk
        return

    raise InvalidSourceError("source stream is not readable")


def _storage_failure(exc: OSError, *, detail: str) -> StorageWriteError:
    """Wrap an ``OSError`` without leaking a path into the message.

    A filesystem path is operator-sensitive (A15), so the public-facing message
    carries only the operation and the errno name.
    """
    return StorageWriteError(f"{detail} ({type(exc).__name__})")


def _unlink_quietly(path: Path) -> None:
    """Remove ``path`` if it exists; never raise (cleanup must not mask)."""
    try:
        path.unlink()
    except OSError:
        pass


def store_upload(
    stream: BinaryIO,
    *,
    storage_root: str | os.PathLike[str],
    job_id: str,
    max_bytes: int,
    filename: str | None,
) -> UploadResult:
    """Stream ``stream`` into durable storage under ``job_id``.

    Steps:

    1. create ``<storage_root>/tmp`` and ``<storage_root>/inputs/<job_id>``;
    2. copy in :data:`CHUNK_SIZE` chunks into ``tmp/<uuid>.part``, hashing and
       counting as it goes - the limit is enforced *on the running count*, so an
       over-sized body is rejected after ``max_bytes`` bytes instead of after
       the whole body has been accepted;
    3. reject an empty upload (``InvalidSourceError``) and an over-sized one
       (``PayloadTooLargeError``) - both after removing the temporary file;
    4. :func:`os.replace` the temporary file onto
       ``inputs/<job_id>/source<safe_suffix>``.
    5. On **any** failure the temporary file is removed before the exception
       propagates, and a committed file is removed if its ``fsync``/rename
       bookkeeping fails, so no orphan is left behind.

    ``filename`` is used only for :func:`safe_suffix`; the returned
    ``relative_path`` never contains it. ``job_id`` is facade-generated, but it
    is still validated here so a programming error cannot become a traversal:
    only ``[A-Za-z0-9._-]`` without ``.``/``..`` segments is accepted.

    This function performs no database work and takes no lock. The caller must
    call it *outside* every store transaction (WP2 invariant).
    """
    if not isinstance(job_id, str) or not job_id:
        raise ValueError("job_id must be a non-empty string")
    if job_id in (".", "..") or any(
        char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
        for char in job_id
    ):
        raise ValueError("job_id must be a safe path segment")
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
        raise ValueError("max_bytes must be a positive integer")

    root = Path(storage_root)
    tmp_dir = root / TMP_DIRNAME
    inputs_dir = root / INPUTS_DIRNAME / job_id

    try:
        tmp_dir.mkdir(parents=True, exist_ok=True)
        inputs_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise _storage_failure(exc, detail="storage is not writable") from exc

    part_path = tmp_dir / f"{uuid.uuid4().hex}.part"
    suffix = safe_suffix(filename)
    target = inputs_dir / f"source{suffix}"

    digest = hashlib.sha256()
    size = 0
    handle: BinaryIO | None = None
    committed = False
    try:
        try:
            handle = open(part_path, "wb")
        except OSError as exc:
            raise _storage_failure(exc, detail="storage is not writable") from exc

        try:
            for chunk in read_chunks(stream, CHUNK_SIZE):
                size += len(chunk)
                if size > max_bytes:
                    raise PayloadTooLargeError(
                        f"upload exceeds the {max_bytes} byte limit"
                    )
                digest.update(chunk)
                handle.write(chunk)
        except OSError as exc:
            raise _storage_failure(exc, detail="storage write failed") from exc

        if size == 0:
            raise InvalidSourceError("uploaded file is empty")

        try:
            handle.flush()
            os.fsync(handle.fileno())
        except OSError as exc:
            raise _storage_failure(exc, detail="storage write failed") from exc
        finally:
            handle.close()
            handle = None

        try:
            os.replace(part_path, target)
            committed = True
            _fsync_directory(inputs_dir)
        except OSError as exc:
            raise _storage_failure(exc, detail="could not commit the upload") from exc
    except BaseException:
        if handle is not None:
            try:
                handle.close()
            except OSError:
                pass
        if committed:
            # The rename succeeded but the durability bookkeeping did not: the
            # call is a failure, so the committed file must not survive it.
            _unlink_quietly(target)
        _unlink_quietly(part_path)
        raise

    # Relative, POSIX-style: this is the stored locator, and a Windows-style
    # separator would be ambiguous in a JSON locator.
    relative = f"{INPUTS_DIRNAME}/{job_id}/source{suffix}"
    return UploadResult(
        relative_path=relative,
        size_bytes=size,
        sha256=digest.hexdigest(),
        safe_suffix=suffix,
    )


def _fsync_directory(directory: Path) -> None:
    """Best-effort ``fsync`` of a directory so the rename survives a crash.

    Not every platform allows opening a directory for ``fsync`` (and some
    filesystems reject it); the rename itself is already atomic, so a failure
    here is not an error the caller can act on.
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
