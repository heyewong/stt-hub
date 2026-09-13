"""Input source adapters (PRD sections 4.2/4.4 and 5, A04/A05).

The **upload** channel was WP2 part 2; WP3 part 1 adds the **URL** channel to
this same module (the execution plan treats the source adapter as one unit, so
WP3 *extends* the module instead of rewriting one - the reasoning is recorded in
``docs/evidence/m1/wp2.md``). The Garage object channel is WP3 part 2 and is not
implemented here.

The URL channel is a **controlled relay**: the facade validates the URL, streams
the bytes into its own storage and only then creates a facade-managed source.
It never hands a client-supplied URL to the execution plane, because M1 must not
assume that the upstream accepts arbitrary URLs (PRD section 4.2). See
:func:`fetch_url`.

Upload guarantees implemented here:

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

* no database access and no store lock - :func:`store_upload` and
  :func:`fetch_url` are called from the HTTP layer *between* store transactions,
  never inside one (WP2/WP3 invariant: no network or file I/O while a store
  transaction is open, and never while holding the store lock);
* the URL channel never follows a redirect blindly: ``httpx`` is configured with
  ``follow_redirects=False`` and every hop is re-validated from scratch by
  :func:`validate_source_url`, so a public host cannot bounce the facade into
  ``127.0.0.1`` or into a host outside ``STT_HUB_ALLOWED_SOURCE_HOSTS``;
* no URL, query string, credential or presigned parameter is ever persisted: the
  stored locator carries a *relative* path and the host name only (A15);
* the **Garage** channel (WP3 part 2) is the one place where a URL signed by this
  process is fetched by this process, and it therefore has its own intake
  (:func:`fetch_garage_object`) rather than reusing the URL channel's rules. That
  separation is deliberate and load-bearing: a Garage endpoint is *expected* to
  resolve to a Tailscale/CGNAT private address, so relaxing the URL channel's SSRF
  rules to accommodate it would open the client-supplied from-url path. The
  Garage path instead accepts only URLs produced by the facade's own presigner
  for the configured endpoint host. See :func:`fetch_garage_object`.
"""

from __future__ import annotations

import hashlib
import ipaddress
import os
import re
import socket
import ssl
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Iterator, Mapping, Sequence
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

__all__ = [
    "CHUNK_SIZE",
    "MAX_SUFFIX_CHARS",
    "TMP_DIRNAME",
    "INPUTS_DIRNAME",
    "MAX_SUFFIX_LENGTH",
    "MAX_URL_CHARS",
    "MAX_REDIRECTS",
    "MAX_GARAGE_KEY_CHARS",
    "MAX_VERSION_ID_CHARS",
    "REDIRECT_STATUSES",
    "ALLOWED_URL_SCHEMES",
    "GARAGE_SOURCE_TYPE",
    "resolve_stored_input",
    "SafeSuffixError",
    "SourceError",
    "PayloadTooLargeError",
    "InvalidSourceError",
    "UnsafeSuffixError",
    "StorageWriteError",
    "UrlNotAllowedError",
    "UrlTooLongError",
    "FetchFailedError",
    "GarageNotConfiguredError",
    "GaragePresignError",
    "UploadResult",
    "UrlResult",
    "GarageObjectResult",
    "SourceFile",
    "read_chunks",
    "safe_suffix",
    "store_upload",
    "validate_source_url",
    "normalise_source_url",
    "source_url_identity",
    "url_filename_hint",
    "fetch_url",
    "validate_garage_object",
    "garage_object_identity",
    "garage_filename_hint",
    "garage_presign_host",
    "make_presigner",
    "fetch_garage_object",
]

#: Read size for streaming copies: 64 KiB keeps syscall overhead negligible
#: while staying small enough that an aborted transfer holds almost nothing.
CHUNK_SIZE = 64 * 1024

#: Longest accepted source URL, in characters. A URL longer than this is not a
#: plausible media pointer; the bound exists so an absurd string cannot be
#: parsed, normalised, hashed and stored on every request. 2048 is the
#: de-facto limit browsers and servers agree on.
MAX_URL_CHARS = 2048

#: Maximum number of *re-validated* redirect hops the relay will follow.
MAX_REDIRECTS = 3

#: Status codes the relay treats as a redirect. ``303`` and ``302`` are followed
#: with ``GET`` (which is what the relay issues anyway); ``307``/``308`` keep the
#: method, which is also ``GET``.
REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})

#: The only schemes a source URL may use. Everything else - ``file``, ``ftp``,
#: ``gopher``, ``data``, ``dict``, ``unix`` - is refused before any resolution
#: or connection is attempted.
ALLOWED_URL_SCHEMES = frozenset({"http", "https"})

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

#: Longest accepted Garage object key, in characters. S3 allows keys up to 1024
#: bytes; the bound exists so an absurd key cannot be parsed, signed and stored
#: on every request, and so a presigned URL built from it stays a sane length.
MAX_GARAGE_KEY_CHARS = 1024

#: Longest accepted ``version_id``, in characters. Version identifiers are opaque
#: strings; this bound is *self-defined* (the task package allows it) and exists
#: for the same reason as the key bound - it is only ever echoed into a signed
#: query parameter, never used to build a path.
MAX_VERSION_ID_CHARS = 256

#: The ``source_type`` value a Garage object source is stored under
#: (``stt_hub.contracts.SOURCE_TYPES``). Spelled here as well so the adapter does
#: not have to import the contracts module for one string.
GARAGE_SOURCE_TYPE = "garage"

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


class UrlNotAllowedError(SourceError):
    """The source URL is not one the facade is willing to fetch.

    Every cause shares one class on purpose: illegal scheme, userinfo, a host
    outside ``STT_HUB_ALLOWED_SOURCE_HOSTS``, a host that resolves to a
    non-public address, an unresolvable host and an over-long URL are all public
    ``400 invalid_request``. The *public message* never echoes the URL: the
    difference between the causes is diagnostic information that a caller who
    supplied the URL already has, while the URL itself is client data that must
    not be reflected (A15).
    """


class UrlTooLongError(UrlNotAllowedError):
    """The URL exceeded :data:`MAX_URL_CHARS`. Subclass kept for tests/telemetry."""


class FetchFailedError(SourceError):
    """The bytes could not be retrieved: public ``502 source_unreachable``.

    Raised for a non-2xx status, a timeout and a transport/connection error. All
    three are *retryable* from the client's point of view (the same request may
    succeed later), which is why they share one public code.
    """


class GarageNotConfiguredError(SourceError):
    """Garage is not configured well enough to serve an object source.

    Public ``503 upstream_unavailable`` with ``retryable=true``: the same request
    will succeed once an operator supplies the endpoint, the bucket and the
    credential, so it is a deployment state and not a client error. The message
    names *which* setting is missing and never its value.
    """


class GaragePresignError(SourceError):
    """The facade could not presign a URL for the object.

    Public ``503 upstream_unavailable``. Every cause is a facade-side defect or a
    misconfiguration (a key that cannot be signed, a credential the signer
    refuses), never something the client can fix by changing the request.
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


def resolve_stored_input(storage_root: str | Path, relative: Any) -> Path | None:
    """Resolve a stored **input** locator to a real file under ``storage_root``.

    The input mirror of ``server.app._resolve_artifact_path``: the same two
    defences (syntactic ``..``/absolute/backslash rejection, then a resolved-path
    containment check that also defeats a symlink pointing outside the root). A
    locator that fails, names a directory, or names a file that no longer exists
    answers ``None`` - the caller turns that into its own honest refusal and
    never echoes the path.

    This exists so the internal source-content route does not have to reach into
    ``server.app``'s private helper to serve bytes it has already authorized.
    """
    if not isinstance(relative, str) or not relative:
        return None
    if "\x00" in relative or "\\" in relative:
        return None
    if relative.startswith("/") or relative.startswith("~"):
        return None
    parts = tuple(part for part in relative.split("/") if part not in ("", "."))
    if not parts or any(part == ".." for part in parts):
        return None
    root = Path(storage_root).resolve()
    candidate = root.joinpath(*parts).resolve()
    if candidate != root and root not in candidate.parents:
        return None
    try:
        return candidate if candidate.is_file() else None
    except OSError:  # pragma: no cover - raced removal
        return None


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


# --------------------------------------------------------------------------- #
# URL source channel (WP3 part 1, PRD section 4.2, A05)
# --------------------------------------------------------------------------- #
#
# The relay is deliberately split into three pure-ish stages so each is testable
# on its own and so the ordering guarantee is structural rather than a matter of
# discipline:
#
#   1. ``validate_source_url`` - every syntactic and address check, performed
#      before a single packet is sent. It is called again, from scratch, for
#      every redirect hop.
#   2. ``_open_stream`` - open the response with ``follow_redirects=False``. Only
#      this function touches the transport, and it receives an already-validated
#      URL.
#   3. the streaming copy - bounded chunks, running SHA-256, hard byte limit,
#      ``os.replace`` onto ``inputs/<job_id>/source<suffix>``.
#
# A client can therefore never make the facade *resolve* (let alone connect to)
# a host that stage 1 did not approve, and cannot make it persist a URL.


def _url_failure(reason: str) -> UrlNotAllowedError:
    """Build a refusal whose message names the *rule*, never the value."""
    return UrlNotAllowedError(f"source url is not allowed: {reason}")


def _public_host(host: str) -> bool:
    """True when the literal ``host`` is a globally routable unicast address.

    ``is_global`` is the primary check: it excludes loopback (``127.0.0.0/8``,
    ``::1``), private (``10/8``, ``172.16/12``, ``192.168/16``, ``fc00::/7``),
    link-local (``169.254/16``, ``fe80::/10``), unspecified (``0.0.0.0``,
    ``::``), reserved/documentation ranges and IPv4-mapped IPv6 forms of all of
    those, for both address families.

    Multicast is checked *separately*, and deliberately so: measured on this
    interpreter, ``ipaddress.ip_address("224.0.0.1").is_global`` is ``True``,
    which would let a URL source address a multicast group. The SSRF rule is
    "public **unicast** only", so the multicast and unspecified flags are part
    of the predicate rather than assumed to be implied.
    """
    address = ipaddress.ip_address(host)
    if address.is_multicast or address.is_unspecified:
        return False
    return address.is_global


def _resolve_host_addresses(host: str) -> tuple[str, ...]:
    """Every address ``host`` currently resolves to, in resolver order.

    Raises :class:`UrlNotAllowedError` when the name cannot be resolved at all.
    An empty answer is treated as a failure too: on some platforms an empty
    result means "no records", and a facade that then connected anyway would be
    guessing.
    """
    try:
        infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError) as exc:
        raise _url_failure("host did not resolve") from exc
    addresses: list[str] = []
    for info in infos:
        sockaddr = info[4]
        if not sockaddr:
            continue
        address = str(sockaddr[0])
        if address not in addresses:
            addresses.append(address)
    if not addresses:
        raise _url_failure("host did not resolve")
    return tuple(addresses)


def _host_is_allowed(host: str, allowed_hosts: Sequence[str]) -> bool:
    """Allowlist membership, case-insensitive and exact.

    A leading ``*.`` entry matches any sub-domain of that suffix; an entry
    without it matches exactly. Suffix matching is *not* done implicitly: the
    empty allowlist refuses every URL, and ``example.invalid`` must not silently
    admit ``notexample.invalid``.
    """
    for entry in allowed_hosts:
        if not isinstance(entry, str) or not entry:
            continue
        candidate = entry.strip().lower()
        if candidate.startswith("*."):
            suffix = candidate[2:]
            if suffix and (host == suffix or host.endswith("." + suffix)):
                return True
        elif host == candidate:
            return True
    return False


def _host_port(parsed: Any) -> tuple[str, int | None]:
    """Return ``(host, port)`` for a parsed URL, refusing malformed port text.

    ``urlsplit`` raises ``ValueError`` for a non-numeric or out-of-range port
    only when the port is read, so it is read here - inside the validated
    boundary - rather than at connection time.
    """
    try:
        port = parsed.port
    except ValueError as exc:
        raise _url_failure("port is not valid") from exc
    host = parsed.hostname
    if not isinstance(host, str) or not host:
        raise _url_failure("host is missing")
    return host, port


def validate_source_url(
    url: Any,
    *,
    allowed_hosts: Sequence[str] | None,
    resolve: bool = True,
    resolver: Any = None,
) -> str:
    """Validate a source URL and return its canonical form.

    Runs **every** check and performs no network I/O beyond DNS. Raises
    :class:`UrlNotAllowedError` (public ``400 invalid_request``) for:

    * a non-string, empty, over-long or control-character-bearing URL;
    * a scheme other than ``http``/``https``;
    * embedded userinfo (``http://user:secret@host/x``) - it is a credential;
    * a missing/empty host;
    * a host outside ``allowed_hosts`` (an empty allowlist refuses everything);
    * a host that resolves to any address that is not globally routable, or that
      does not resolve at all.

    ``resolve=False`` skips the address checks (``resolver`` likewise replaces
    the default resolver) - both exist so unit tests can exercise the syntactic
    rules without depending on DNS. The HTTP path always uses the defaults.

    Returning the *canonical* form matters for idempotency: two spellings of the
    same resource must produce one fingerprint (see :func:`normalise_source_url`).
    """
    if not isinstance(url, str):
        raise _url_failure("url must be a string")
    if not url or url != url.strip():
        raise _url_failure("url must be a non-empty string without surrounding whitespace")
    if len(url) > MAX_URL_CHARS:
        raise UrlTooLongError(f"source url is longer than {MAX_URL_CHARS} characters")
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in url):
        raise _url_failure("url must not contain control characters")
    if "#" in url:
        # A fragment is client-side only: it is not sent to the server and must
        # not participate in identity.
        url = url.split("#", 1)[0]
        if not url:
            raise _url_failure("url must include a scheme and a host")

    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise _url_failure("url could not be parsed") from exc

    scheme = parsed.scheme.lower()
    if scheme not in ALLOWED_URL_SCHEMES:
        raise _url_failure("scheme must be http or https")
    if "@" in (parsed.netloc or ""):
        raise _url_failure("userinfo is not allowed in a source url")

    host, _port = _host_port(parsed)
    lowered_host = host.lower()
    if not _host_is_allowed(lowered_host, allowed_hosts or ()):
        raise _url_failure("host is not in the allowed source host list")

    if resolve:
        lookup = resolver if resolver is not None else _resolve_host_addresses
        answered = False
        for address in lookup(lowered_host):
            answered = True
            text = str(address)
            if text.startswith("[") and text.endswith("]"):  # bracketed IPv6
                text = text[1:-1]
            if "%" in text:  # scoped address: link-local by definition
                raise _url_failure("host resolves to a non-public address")
            try:
                allowed = _public_host(text)
            except ValueError as exc:
                raise _url_failure("host did not resolve") from exc
            if not allowed:
                raise _url_failure("host resolves to a non-public address")
        if not answered:
            # A resolver that answers with nothing is not permission to connect:
            # several platforms return an empty list for "no records", and a
            # facade that proceeded would be guessing at the address.
            raise _url_failure("host did not resolve")

    return normalise_source_url(url)


def resolve_validated_addresses(
    url: Any,
    *,
    allowed_hosts: Sequence[str] | None,
    resolver: Any = None,
) -> tuple[str, tuple[str, ...]]:
    """Validate ``url`` **and return the exact addresses it was validated against**.

    This is the resolution half of the anti-rebinding design, and the reason it
    returns both the canonical URL and the address tuple is that the caller must
    connect to *one of those addresses* rather than let the HTTP stack resolve
    the host name a second time.

    The rebinding window this closes is the whole point: ``validate_source_url``
    resolving a name to a public address proves nothing if the socket layer then
    performs its own, independent lookup - an attacker-controlled name can
    answer "public" to the first lookup and "``127.0.0.1``" to the second, and
    the facade connects to loopback having "validated" a public address. So the
    resolution performed here is the *only* one for this hop, and its result is
    handed to the transport, which is forbidden from resolving anything.

    Raises :class:`UrlNotAllowedError` for every syntactic or address refusal,
    with exactly the rules (and messages) of :func:`validate_source_url`; the
    empty answer and any non-public address are still hard refusals, and the
    allowlist is still consulted first. There is no "skip the address check"
    path: ``resolver`` replaces *which* lookup runs, never whether its answer is
    checked.
    """
    canonical = validate_source_url(url, allowed_hosts=allowed_hosts, resolve=False)
    parsed = urlsplit(canonical)
    host, _port = _host_port(parsed)
    lookup = resolver if resolver is not None else _resolve_host_addresses

    addresses: list[str] = []
    for address in lookup(host.lower()):
        text = str(address)
        if text.startswith("[") and text.endswith("]"):  # bracketed IPv6
            text = text[1:-1]
        if "%" in text:  # scoped address: link-local by definition
            raise _url_failure("host resolves to a non-public address")
        try:
            allowed = _public_host(text)
        except ValueError as exc:
            raise _url_failure("host did not resolve") from exc
        if not allowed:
            raise _url_failure("host resolves to a non-public address")
        if text not in addresses:
            addresses.append(text)

    if not addresses:
        # An empty answer is not permission to connect: several platforms return
        # an empty list for "no records", and a facade that proceeded would be
        # guessing at the address.
        raise _url_failure("host did not resolve")

    return canonical, tuple(addresses)


def _url_origin(url: str) -> tuple[str, str, int]:
    """``(scheme, host, port)`` of a validated absolute URL.

    The port is explicit (``80``/``443`` when the URL omits it) because the
    pinned transport needs a concrete port to connect to, and the host is the
    *name* the URL used - it is what the origin, the ``Host`` header and the TLS
    SNI/certificate check must all agree on.
    """
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host, port = _host_port(parsed)
    if port is None:
        port = 443 if scheme == "https" else 80
    return scheme, host, port


class _PinnedNetworkBackend:
    """A ``httpcore`` network backend that only ever connects to given IPs.

    This is the enforcement point of "resolve once, then bind". The class
    implements ``httpcore.NetworkBackend`` and connects to the **address
    literal** it is handed, so no name resolution happens below this line - not
    by this code, and not by ``httpcore``, which passes the origin host straight
    through to the backend for exactly this reason.

    ``allowed`` is the set of addresses the *current hop* was validated against.
    A connection attempt to anything outside it is refused rather than
    attempted, which is what makes a redirect to a new host a hard failure
    unless that host went through its own validation. Addresses are tried in the
    resolver's order, so a multi-A/AAAA host still behaves like a normal client
    while staying inside the validated set.
    """

    def __init__(self, allowed: Iterable[str], *, connect_timeout: float | None = None) -> None:
        self._allowed: tuple[str, ...] = tuple(dict.fromkeys(str(a) for a in allowed))
        self._timeout = connect_timeout

    @property
    def allowed(self) -> tuple[str, ...]:
        """The addresses this backend is permitted to reach, in resolver order."""
        return self._allowed

    def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Any = None,
    ) -> Any:
        """Open a TCP connection to a literal address inside the validated set.

        Deliberately *not* a name lookup: ``host`` must already be one of the
        validated addresses. Anything else raises ``httpcore.ConnectError`` so
        the failure is indistinguishable, to the caller, from an ordinary
        unreachable origin - the refusal is a transport failure, not a new error
        class the HTTP layer would have to know about.
        """
        import httpcore
        from httpcore._backends.sync import SyncStream

        candidate = str(host).strip().strip("[]")
        if "%" in candidate:
            candidate = candidate.split("%", 1)[0]
        if candidate not in self._allowed:
            raise httpcore.ConnectError(
                "refusing to connect to an address that was not validated for this hop"
            )

        try:
            address = ipaddress.ip_address(candidate)
        except ValueError as exc:  # pragma: no cover - validated upstream
            raise httpcore.ConnectError("refusing to connect to a non-address") from exc

        family = socket.AF_INET6 if address.version == 6 else socket.AF_INET
        sock = socket.socket(family, socket.SOCK_STREAM)
        try:
            sock.settimeout(timeout if timeout is not None else self._timeout)
            if local_address:
                sock.bind((local_address, 0))
            # The literal address, never a name: this call cannot trigger a
            # second DNS lookup, which is the property the whole class exists
            # for.
            sock.connect((candidate, port))
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if socket_options:
                for option in socket_options:  # pragma: no cover - unused today
                    sock.setsockopt(*option)
        except BaseException:
            sock.close()
            raise
        return SyncStream(sock)

    def connect_unix_socket(self, *args: Any, **kwargs: Any) -> Any:  # pragma: no cover
        import httpcore

        raise httpcore.ConnectError("unix sockets are not a supported source origin")

    def sleep(self, seconds: float) -> None:
        import time

        time.sleep(seconds)


def _source_tls_context() -> ssl.SSLContext:
    """The TLS context used for an ``https`` source hop.

    Created through :func:`ssl.create_default_context` so that certificate
    verification and hostname checking are **on** (``verify_mode`` is
    ``CERT_REQUIRED`` and ``check_hostname`` is ``True``); the facade never
    passes ``verify=False`` and never installs a context that disables either.
    The context is what proves the peer is the host named in the URL, because
    the transport supplies that host name as the SNI/``server_hostname`` even
    though the socket itself is pinned to an IP.
    """
    context = ssl.create_default_context()
    if not context.check_hostname or context.verify_mode != ssl.CERT_REQUIRED:
        # Defensive: a platform default that disabled verification would make
        # pinning pointless (any peer could impersonate the host). Refuse rather
        # than continue with an unverified connection.
        raise FetchFailedError("source could not be retrieved")
    return context


def _pinned_transport(url: str, addresses: Sequence[str]) -> Any:
    """Build the production transport for one validated hop.

    The transport is an ``httpx.HTTPTransport`` whose pool is given

    * a network backend restricted to ``addresses`` - so the socket goes to an
      address this hop was validated against and nowhere else;
    * the real ``https`` origin host as the SNI/``server_hostname``, so TLS
      still authenticates the *name* even though the socket is pinned to an IP;
    * ``trust_env=False``, so an unreviewed ``HTTP_PROXY``/``HTTPS_PROXY``/
      ``ALL_PROXY``/``NO_PROXY`` inherited from the environment can never
      re-route a source fetch. The production source client therefore has
      exactly one egress path: the validated address.

    ``follow_redirects=False`` is a property of the client/request, not of this
    function, and is asserted at the call sites.
    """
    import httpcore
    import httpx

    scheme, _host, port = _url_origin(url)
    ssl_context = _source_tls_context() if scheme == "https" else None
    backend = _PinnedNetworkBackend(addresses)
    pool = httpcore.ConnectionPool(
        ssl_context=ssl_context,
        max_connections=1,
        max_keepalive_connections=0,
        http1=True,
        http2=False,
        retries=0,
        network_backend=backend,
    )
    transport = httpx.HTTPTransport(
        trust_env=False, http1=True, http2=False, retries=0
    )
    # ``HTTPTransport`` builds its own pool in ``__init__``; replacing it with
    # the pinned one is what installs the restriction. The original pool holds
    # no socket yet, so closing it here leaks nothing.
    try:
        transport._pool.close()
    except Exception:  # pragma: no cover - defensive
        pass
    transport._pool = pool
    return transport


def _transport_of(client: Any) -> Any:
    """The transport an ``httpx.Client`` would use for an absolute URL.

    ``httpx`` picks a transport per request through ``_transport_for_url``;
    calling it directly avoids guessing at mounts and is the same decision the
    client itself would make.
    """
    resolver = getattr(client, "_transport_for_url", None)
    if callable(resolver):
        try:
            return resolver(_httpx().URL("http://example.invalid/"))
        except Exception:  # pragma: no cover - defensive
            return None
    return None


def _is_network_transport(transport: Any) -> bool:
    """True when ``transport`` really opens sockets and must therefore be pinned.

    An ``httpx.HTTPTransport`` (and its subclasses) is the only transport that
    performs network I/O. Anything else - most importantly ``MockTransport`` -
    answers in-process, so there is no socket to bind and no rebinding window to
    close; the pinning seam exists precisely so those pure-logic tests keep
    working unchanged. The distinction is made structurally, not by name: a
    transport is "network" if it is an ``HTTPTransport`` instance.
    """
    httpx = _httpx()
    network = getattr(httpx, "HTTPTransport", None)
    if network is not None and isinstance(transport, network):
        return True
    # Any transport exposing an httpcore pool is a network transport even if it
    # is not a plain HTTPTransport (e.g. an HTTPProxy wrapper).
    return hasattr(transport, "_pool")


def _pinned_send(client: Any, url: str, addresses: Sequence[str]) -> Any:
    """Send one ``GET`` for ``url``, connecting only to a validated address.

    Three things must be true at once for this to be both safe and correct, and
    ``httpcore``'s ``Origin`` is what makes them compatible:

    * **which socket** - the request URL's host is rewritten to one *address
      literal* from ``addresses``, so ``httpcore`` hands that literal to the
      transport backend, which refuses anything outside the validated set. No
      name resolution can happen below this line.
    * **which name is authenticated** - ``sni_hostname`` is the original URL
      host, which ``httpcore`` passes as ``server_hostname`` to ``start_tls``.
      Certificate verification therefore still checks the *name* from the URL
      (``check_hostname`` stays on), even though the socket went to an IP.
    * **which ``Host`` the origin sees** - the ``Host`` header is set from the
      original host (and non-default port), so a virtual-hosting origin routes
      the request exactly as it would for a normal client.

    Each address in ``addresses`` is tried in resolver order, which is what makes
    a multi-A/AAAA host behave like an ordinary client while staying strictly
    inside the validated set. A connection failure is *not* an excuse to resolve
    again: when the set is exhausted the fetch fails.

    The production client's network transport is rebuilt per attempt with the
    pinned backend, so a redirect to another host cannot inherit this hop's
    pinned set - it gets its own, built from its own validated addresses. An
    explicitly injected **non-network** transport (``MockTransport``) is used as
    it is: it opens no socket, so there is nothing to pin, and the seam that
    keeps pure-logic tests offline stays intact. That seam can never be used to
    reach a real host, and no production path constructs a mock.
    """
    httpx = _httpx()
    scheme, host, port = _url_origin(url)
    default_port = 443 if scheme == "https" else 80
    host_header = host if port == default_port else f"{host}:{port}"
    parsed = urlsplit(url)

    injected = _transport_of(client)
    if injected is not None and not _is_network_transport(injected):
        # In-process transport (mock): no socket, so no pinning to apply. The
        # Host header and SNI extension are still set, so a test asserts the
        # same request shape the production transport would send.
        request = client.build_request("GET", url)
        request.headers["host"] = host_header
        request.extensions["sni_hostname"] = host
        return injected.handle_request(request)

    last_error: BaseException | None = None
    for address in addresses:
        literal = f"[{address}]" if ":" in address else address
        pinned_url = urlunsplit(
            (scheme, f"{literal}:{port}", parsed.path, parsed.query, "")
        )
        transport = _pinned_transport(url, addresses)
        request = client.build_request("GET", pinned_url)
        # The origin must see the real host, and TLS must authenticate it.
        request.headers["host"] = host_header
        request.extensions["sni_hostname"] = host
        try:
            response = transport.handle_request(request)
        except BaseException as exc:
            _close_transport(transport)
            last_error = exc
            continue
        # The transport owns the connection the response streams from, so it is
        # attached to the response and closed when the response is closed.
        try:
            response.extensions["stt_transport"] = transport
        except Exception:  # pragma: no cover - defensive
            _close_transport(transport)
        return response

    if last_error is not None:
        raise last_error
    # No addresses at all: ``resolve_validated_addresses`` refuses this case, so
    # reaching here would mean the caller skipped it.
    raise _url_failure("host did not resolve")


def _close_transport(transport: Any) -> None:
    """Close a pinned transport; never raise (cleanup must not mask)."""
    close = getattr(transport, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # pragma: no cover - best effort
            pass


def normalise_source_url(url: str) -> str:
    """Canonical spelling of a source URL, used for identity and de-duplication.

    * scheme and host are lower-cased; the host is IDNA-encoded so ``BÜCHER``
      and ``xn--bcher-kva`` are one identity;
    * a default port (``:80`` for http, ``:443`` for https) is dropped;
    * an empty path becomes ``/``; dot segments are removed and a stray ``//``
      is collapsed, because those two spellings address the same resource;
    * the query is **kept** and sorted by key - see PRD section 5 and the ruling
      recorded in ``docs/evidence/m1/wp3.md``: a query can change the content
      that is returned, so dropping it would make two genuinely different
      sources share one identity and silently answer a replay with the wrong
      Job. Sorting (rather than dropping) makes ``?b=2&a=1`` and ``?a=1&b=2``
      the same identity without hiding any parameter;
    * the fragment is dropped (it never reaches a server).

    Credentials never appear: userinfo is refused before this point.
    """
    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    try:
        host = host.encode("idna").decode("ascii")
    except (UnicodeError, ValueError):  # pragma: no cover - exotic labels
        pass
    if ":" in host:  # IPv6 literal
        host = f"[{host}]"
    port = parsed.port
    if port is not None and not (
        (scheme == "http" and port == 80) or (scheme == "https" and port == 443)
    ):
        host = f"{host}:{port}"
    path = _normalise_path(parsed.path)
    query = _normalise_query(parsed.query)
    return urlunsplit((scheme, host, path, query, ""))


def _normalise_path(path: str) -> str:
    """Remove dot segments and collapse repeated slashes in a URL path.

    Purely textual (RFC 3986 section 5.2.4 semantics): no percent-decoding, so
    an encoded ``%2e%2e`` is left alone - it is a different request at the
    origin, and rewriting it would let a client change what the facade asks for
    while keeping one identity.
    """
    if not path:
        return "/"
    parts: list[str] = []
    for segment in path.split("/"):
        if segment in ("", "."):
            continue
        if segment == "..":
            if parts:
                parts.pop()
            continue
        parts.append(segment)
    trailing = path.endswith(("/", "/.", "/.."))
    normalised = "/" + "/".join(parts)
    if trailing and normalised != "/":
        normalised += "/"
    return normalised


def _normalise_query(query: str) -> str:
    """Sort query parameters for identity, preserving their raw text.

    Values are *not* re-encoded: the stored identity must describe exactly what
    the relay will request. Only the order of ``key=value`` pairs is
    canonicalised, so a client that reorders parameters still hits the same Job.
    """
    if not query:
        return ""
    pairs = [pair for pair in query.split("&") if pair]
    pairs.sort()
    return "&".join(pairs)


def source_url_identity(url: str) -> dict[str, Any]:
    """Identity of a URL source for fingerprinting (PRD section 5).

    The normalized URL *is* the identity, deliberately including its query: the
    facade cannot know whether ``?token=...`` changes the content, so it assumes
    it does.
    """
    return {"url": normalise_source_url(url)}


def url_filename_hint(url: str) -> str | None:
    """Last path segment of a source URL, for ``jobs.filename`` metadata only.

    Never used to build a path: :func:`safe_suffix` reduces it to an extension
    and the stored name is always ``source<suffix>``. A URL whose last segment
    is empty, ``..`` or otherwise useless yields ``None`` so the column stays
    honest ("no name was available") instead of holding a placeholder.
    """
    parsed = urlsplit(url)
    segments = [segment for segment in parsed.path.split("/") if segment]
    if not segments:
        return None
    candidate = segments[-1]
    if candidate in (".", "..") or "/" in candidate or "\\" in candidate:
        return None
    return candidate


@dataclass(frozen=True)
class UrlResult:
    """Outcome of a completed URL relay: identity and local artifact."""

    relative_path: str
    size_bytes: int
    sha256: str
    safe_suffix: str
    host: str
    url: str
    filename_hint: str | None
    redirects: int
    #: Addresses the connection was permitted to use, in hop order (the
    #: *validated* set, one entry per address per hop). Diagnostic only: it is
    #: what lets a test prove that the socket was bound to a validated address
    #: and that no other address was reachable. Never stored, never logged.
    pinned_addresses: tuple[str, ...] = ()
    #: Number of name resolutions the relay performed. It is exactly the number
    #: of hops (plus the pre-check) - a value that grows super-linearly with
    #: hops is the rebinding defect.
    resolutions: int = 0

    def __post_init__(self) -> None:
        if self.relative_path.startswith("/") or "\\" in self.relative_path:
            raise ValueError("relative_path must be a relative POSIX path")
        if self.size_bytes < 0:
            raise ValueError("size_bytes must not be negative")
        if len(self.sha256) != 64:
            raise ValueError("sha256 must be a 64-character hex digest")

    def locator(self) -> dict[str, Any]:
        """Locator document stored in ``jobs.source_locator_json``.

        Only the relative path, the digest, the size and the **host**. The full
        URL is absent by construction: it may carry a presigned signature, a
        token or a private path, and the facade never needs it again once the
        bytes are local.
        """
        return {
            "rel_path": self.relative_path,
            "size_bytes": self.size_bytes,
            "sha256": self.sha256,
            "host": self.host,
        }


#: Backwards/forwards-compatible name for "the file an adapter produced".
SourceFile = UploadResult


class _DiscardingStream:
    """A writable sink that keeps nothing, for a response we are about to reject.

    Used for the 413 path when ``Content-Length`` already proves the body is too
    large: the response must still be *closed* correctly (httpx requires the body
    to be consumed or the connection dropped), but not one byte of it should ever
    reach the disk.
    """

    def write(self, data: bytes) -> int:  # pragma: no cover - trivial
        return len(data)


def _source_suffix(url: str) -> str:
    """Safe storage suffix for a URL source (same rule as an upload)."""
    return safe_suffix(url_filename_hint(url) or "")


def fetch_url(
    url: str,
    *,
    storage_root: str | os.PathLike[str],
    job_id: str,
    max_bytes: int,
    allowed_hosts: Sequence[str] | None,
    connect_timeout: float,
    total_timeout: float,
    max_redirects: int = MAX_REDIRECTS,
    client: Any = None,
    resolver: Any = None,
) -> UrlResult:
    """Relay ``url`` into durable storage under ``job_id``.

    ``url`` must already have passed :func:`validate_source_url`; this function
    validates it *again* anyway, because the HTTP layer's earlier check is not a
    reason for the adapter to trust its input - and every redirect target is
    validated **and re-resolved** from scratch here.

    The connection is **bound to the addresses this hop was validated against**:
    see :func:`resolve_validated_addresses` and :class:`_response_stream`. The
    HTTP stack is never allowed to resolve the host name itself, which is what
    closes the DNS-rebinding window between "the address looked public" and "the
    socket was opened".

    Failure mapping (all after removing the temporary file):

    * :class:`UrlNotAllowedError` - a hop failed validation, or DNS failed;
      public ``400``.
    * :class:`PayloadTooLargeError` - ``Content-Length`` over ``max_bytes``
      (rejected before the body is read), or the running byte count crossed the
      limit; public ``413``.
    * :class:`FetchFailedError` - non-2xx status, timeout or transport error;
      public ``502 source_unreachable`` (retryable).
    * :class:`InvalidSourceError` - the response body was empty; public ``400``.
    * :class:`StorageWriteError` - the local filesystem failed; public ``507``.

    ``client`` is an injected ``httpx.Client`` used by tests; when omitted, a
    dedicated client is built from the two timeouts, with ``trust_env=False`` so
    no environment proxy can re-route the fetch, and closed before returning.
    Either way each hop's socket is opened by the pinned transport, so an
    injected client changes which *client* is used, never whether the connection
    is bound to a validated address. ``resolver`` is the address-lookup seam:
    it replaces *which* lookup produces the candidate addresses, and those
    addresses are still all checked and still the only ones connectable.

    The blocking HTTP work happens in whatever thread calls this function -
    never on the event loop, and never while a store transaction is open.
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

    # A *syntactic* pre-check only, before any storage or network work: it
    # normalises the URL (which the stored suffix is derived from) and refuses a
    # bad scheme/host/length early. The **address** check is deliberately *not*
    # done here: the transfer below resolves and validates each hop exactly
    # once, and doing it here too would mean two lookups for one hop - which is
    # the shape of the rebinding defect, and would also make the set the socket
    # uses a different lookup from the one that was checked.
    current = validate_source_url(
        url, allowed_hosts=allowed_hosts, resolve=False
    )
    suffix = _source_suffix(current)

    root = Path(storage_root)
    tmp_dir = root / TMP_DIRNAME
    inputs_dir = root / INPUTS_DIRNAME / job_id
    try:
        tmp_dir.mkdir(parents=True, exist_ok=True)
        inputs_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise _storage_failure(exc, detail="storage is not writable") from exc

    part_path = tmp_dir / f"{uuid.uuid4().hex}.part"
    target = inputs_dir / f"source{suffix}"
    redirects = 0

    try:
        stream = _response_stream(
            current,
            client=client,
            connect_timeout=connect_timeout,
            total_timeout=total_timeout,
            max_bytes=max_bytes,
            allowed_hosts=allowed_hosts,
            max_redirects=max_redirects,
            resolver=resolver,
        )
        with stream as (response, final_url):
            redirects = int(getattr(response, "extensions", {}).get("stt_redirects", 0))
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
                    for chunk in _iter_response_chunks(response, max_bytes):
                        size += len(chunk)
                        if size > max_bytes:
                            raise PayloadTooLargeError(
                                f"source exceeds the {max_bytes} byte limit"
                            )
                        digest.update(chunk)
                        handle.write(chunk)
                except OSError as exc:
                    raise _storage_failure(exc, detail="storage write failed") from exc

                if size == 0:
                    raise InvalidSourceError("source is empty")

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
                    raise _storage_failure(exc, detail="could not commit the download") from exc
            except BaseException:
                if handle is not None:
                    try:
                        handle.close()
                    except OSError:
                        pass
                if committed:
                    _unlink_quietly(target)
                _unlink_quietly(part_path)
                raise
    except BaseException:
        # Belt and braces: a failure before the inner block (during connect or
        # redirect handling) must not leave a part file behind either.
        _unlink_quietly(part_path)
        raise

    host = urlsplit(final_url).hostname or ""
    return UrlResult(
        relative_path=f"{INPUTS_DIRNAME}/{job_id}/source{suffix}",
        size_bytes=size,
        sha256=digest.hexdigest(),
        safe_suffix=suffix,
        host=host.lower(),
        url=final_url,
        filename_hint=url_filename_hint(final_url),
        redirects=redirects,
        pinned_addresses=tuple(stream.attempted),
        resolutions=stream.resolutions,
    )


class _response_stream:
    """Context manager yielding ``(response, final_url)`` for one relay.

    Owns the whole "resolve once, connect to a validated address, follow at most
    ``max_redirects`` hops, re-validate and **re-resolve** every hop" dance so
    that :func:`fetch_url` only ever sees a 2xx response or an exception.

    The anti-rebinding property is structural here: for each hop this class

    1. resolves the host name **once** (:func:`resolve_validated_addresses`) and
       keeps the resulting address set;
    2. refuses the hop outright if any address in that set is not public;
    3. hands that same set to :func:`_pinned_send`, whose transport may only
       connect to an address inside it.

    No layer below performs a second lookup: the HTTP stack is given an address
    literal, so a name that answers "public" to the check and "loopback" to the
    connection cannot reach loopback. A redirect starts a fresh hop, so its
    target is resolved, checked and pinned on its own - the previous hop's
    addresses are not carried over.

    The client (when injected) is *not* closed here - the caller owns it; a
    client built internally is closed on exit. Each hop's pinned transport is
    attached to its response and closed with it.
    """

    def __init__(
        self,
        url: str,
        *,
        client: Any,
        connect_timeout: float,
        total_timeout: float,
        max_bytes: int,
        allowed_hosts: Sequence[str] | None,
        max_redirects: int,
        resolver: Any,
    ) -> None:
        self._url = url
        self._client = client
        self._connect_timeout = connect_timeout
        self._total_timeout = total_timeout
        self._max_bytes = max_bytes
        self._allowed_hosts = allowed_hosts
        self._max_redirects = max_redirects
        self._resolver = resolver
        self._owned: Any = None
        #: Observability for tests/evidence: the addresses actually handed to
        #: the transport, per hop, in order. Never a URL and never a body.
        self.attempted: list[str] = []
        #: How many times this relay resolved a name. Always one per hop, and
        #: never more - a second resolution for one hop is the rebinding bug.
        self.resolutions: int = 0

    def __enter__(self) -> tuple[Any, str]:
        httpx = _httpx()
        timeout = httpx.Timeout(self._total_timeout, connect=self._connect_timeout)
        if self._client is None:
            client = httpx.Client(
                timeout=timeout,
                follow_redirects=False,
                # The production source client never inherits a proxy or CA
                # bundle from the environment: an unreviewed HTTP_PROXY could
                # otherwise re-route a validated fetch to a different host.
                trust_env=False,
            )
            self._owned = client
        else:
            client = self._client

        current = self._url
        redirects = 0
        try:
            while True:
                # The hop's single resolution. Everything below is bound to
                # exactly these addresses.
                current, addresses = resolve_validated_addresses(
                    current,
                    allowed_hosts=self._allowed_hosts,
                    resolver=self._resolver,
                )
                self.resolutions += 1
                self.attempted.extend(addresses)

                response = self._send(client, current, addresses)
                status = int(getattr(response, "status_code", 0))
                if status in REDIRECT_STATUSES:
                    location = response.headers.get("location")
                    _close_response(response)
                    if not location:
                        raise FetchFailedError("source returned a redirect without a location")
                    if redirects >= self._max_redirects:
                        raise FetchFailedError("source redirected too many times")
                    redirects += 1
                    try:
                        current = urljoin(current, location)
                    except ValueError as exc:  # pragma: no cover - exotic location
                        raise _url_failure("redirect location could not be parsed") from exc
                    # The next loop iteration re-validates *and re-resolves* the
                    # hop from scratch: scheme, userinfo, allowlist, every
                    # address, and its own pinned transport. Nothing about the
                    # previous hop is reused - in particular not its addresses.
                    continue

                if status < 200 or status >= 300:
                    _close_response(response)
                    raise FetchFailedError(f"source returned HTTP {status}")

                declared = _declared_length(response)
                if declared is not None and declared > self._max_bytes:
                    # Refuse on the declaration *without reading the body*: this
                    # is the whole point of consulting Content-Length, and it
                    # means a hostile 100 GiB body costs nothing.
                    _close_response(response)
                    raise PayloadTooLargeError(
                        f"source declares more than the {self._max_bytes} byte limit"
                    )
                if redirects:
                    response.extensions["stt_redirects"] = redirects
                return response, current
        except BaseException:
            self._close_owned()
            raise

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self._close_owned()
        return False

    def _send(self, client: Any, url: str, addresses: Sequence[str]) -> Any:
        httpx = _httpx()
        try:
            # One request over a transport pinned to this hop's validated
            # addresses. ``follow_redirects`` is irrelevant here because the
            # transport is driven directly: this loop is the only redirect
            # handler on the path, and every hop comes back through it.
            return _pinned_send(client, url, addresses)
        except httpx.TooManyRedirects as exc:  # pragma: no cover - disabled by default
            raise FetchFailedError("source redirected too many times") from exc
        except (httpx.HTTPError, OSError) as exc:
            # Connection refused, reset, TLS failure, read/connect timeout: all
            # one public answer. The exception text is not propagated - it can
            # name the host and port.
            raise FetchFailedError("source could not be retrieved") from exc

    def _close_owned(self) -> None:
        if self._owned is not None:
            try:
                self._owned.close()
            except Exception:  # pragma: no cover - best effort
                pass
            self._owned = None


def _httpx() -> Any:
    """Import ``httpx`` lazily so importing this module stays cheap/inert."""
    import httpx

    return httpx


def _close_response(response: Any) -> None:
    """Close a streamed response we are not going to read.

    Also closes the per-hop pinned transport attached by :func:`_pinned_send`,
    because the socket the response streams from is owned by that transport's
    pool: closing only the response would leave the connection (and its pool)
    alive for the rest of the request.
    """
    close = getattr(response, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # pragma: no cover - best effort
            pass
    transport = None
    extensions = getattr(response, "extensions", None)
    if isinstance(extensions, Mapping):
        transport = extensions.get("stt_transport")
    if transport is not None:
        _close_transport(transport)


def _declared_length(response: Any) -> int | None:
    """``Content-Length`` in bytes, or ``None`` when absent/unusable."""
    raw = response.headers.get("content-length")
    if raw is None:
        return None
    try:
        value = int(str(raw).strip(), 10)
    except (TypeError, ValueError):
        return None
    return value if value >= 0 else None


def _iter_response_chunks(response: Any, max_bytes: int) -> Iterator[bytes]:
    """Yield the response body in bounded chunks, aborting early on overflow.

    ``iter_bytes`` is asked for :data:`CHUNK_SIZE` so a huge body never becomes a
    huge buffer. The generator stops the moment the running total has passed
    ``max_bytes`` - the caller counts again, so the limit holds even if a chunk
    is longer than requested.
    """
    seen = 0
    try:
        for chunk in response.iter_bytes(CHUNK_SIZE):
            if not chunk:
                continue
            seen += len(chunk)
            yield chunk
            if seen > max_bytes:
                return
    except Exception as exc:  # httpx transport errors and read timeouts
        raise FetchFailedError("source could not be retrieved") from exc
    finally:
        _close_response(response)


# --------------------------------------------------------------------------- #
# Garage object channel (WP3 part 2, PRD section 4.2, A05)
# --------------------------------------------------------------------------- #
#
# The Garage channel has **two** modes and only one of them touches the disk.
#
#   * ``passthrough`` (the default): the facade stores the object's *identity*
#     and nothing else. The dispatcher (WP5) presigns a short-lived URL at submit
#     time and passes it upstream as the multipart ``audio_url`` that WP0 pinned
#     as supported. This module therefore never downloads anything on that path -
#     which is exactly what makes "same identity -> same job" cheap and what the
#     e2e test asserts by looking for the *absence* of an input file.
#
#   * ``relay`` (the fallback the PRD reserves for a pinned upstream that cannot
#     take a URL): the facade presigns a URL itself and downloads it into its own
#     storage, reusing the URL channel's streaming/sha256/limit/timeout logic.
#
# The security boundary between the two is the important part:
#
#   ``fetch_garage_object`` does **not** run ``validate_source_url``. A Garage
#   endpoint is expected to resolve to a Tailscale/CGNAT private address, so
#   applying the URL channel's "public unicast only" rule would either break the
#   legitimate case or - far worse - tempt someone to relax that rule for the
#   client-supplied from-url path too. Instead this path accepts a URL only if
#   (a) **this process** produced it, in this call, via the injected presigner,
#   and (b) its host is byte-equal to the host parsed out of the configured
#   ``STT_HUB_GARAGE_ENDPOINT``. Redirects are still not followed, the byte limit
#   and the timeouts still apply, and the client's ``bucket``/``key`` never become
#   a URL by themselves - they only reach the network through the presigner.
#
# Nothing on this path relaxes anything for ``from-url``: that channel keeps its
# own allowlist and address rules untouched, and its tests are unchanged.


def _garage_failure(reason: str) -> InvalidSourceError:
    """Build a refusal whose message names the *rule*, never the value."""
    return InvalidSourceError(f"garage source is not valid: {reason}")


def _garage_text(value: Any, *, field: str, max_chars: int) -> str:
    """Validate one Garage identity field: a non-empty, control-free string."""
    if not isinstance(value, str) or not value:
        raise _garage_failure(f"{field} must be a non-empty string")
    if value != value.strip():
        raise _garage_failure(f"{field} must not have surrounding whitespace")
    if len(value) > max_chars:
        raise _garage_failure(f"{field} must be at most {max_chars} characters")
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in value):
        raise _garage_failure(f"{field} must not contain control characters")
    return value


def validate_garage_object(
    source: Mapping[str, Any],
    *,
    configured_bucket: str | None,
) -> dict[str, Any]:
    """Validate a ``source`` object of type ``garage`` and return its identity.

    The returned document is exactly ``{"type", "bucket", "key", "version_id"}``
    and is what gets stored verbatim in ``jobs.source_locator_json``: an object
    *identity*, never a URL. ``version_id`` is ``None`` when the client did not
    send one (the object's current version is then implied).

    Refusals (public ``400 invalid_request``):

    * ``bucket`` missing, not a string or empty;
    * ``bucket`` different from the configured ``STT_HUB_GARAGE_BUCKET`` - the
      facade reads from exactly one bucket, so "a bucket it was not configured
      for" is a client error and not an upstream probe;
    * ``key`` missing, not a string, empty, over-long or carrying control
      characters;
    * ``version_id`` present but empty, over-long or carrying control characters.

    **No value is ever echoed.** Not the bucket, not the key, not the
    ``version_id``: the messages name the field and the rule only, because a
    Garage key is a private-corpus path and the refusal is rendered into a
    response body, a log line and an error document (A15).
    """
    if not isinstance(configured_bucket, str) or not configured_bucket:
        # Same public shape as every other "Garage is not configured" case; the
        # route maps this to 503 before it ever gets here.
        raise GarageNotConfiguredError(
            f"{GARAGE_SOURCE_TYPE} source requires a configured bucket"
        )

    bucket = source.get("bucket")
    if not isinstance(bucket, str) or not bucket:
        raise _garage_failure("bucket must be a non-empty string")
    if bucket != configured_bucket:
        # Deliberately does not echo the supplied value, and deliberately does
        # not say what the configured one is.
        raise _garage_failure(
            "bucket does not match the configured garage bucket"
        )

    key = _garage_text(
        source.get("key"), field="key", max_chars=MAX_GARAGE_KEY_CHARS
    )
    if key.startswith("/"):
        raise _garage_failure("key must not start with '/'")

    version_id = source.get("version_id")
    if version_id is not None:
        version_id = _garage_text(
            version_id, field="version_id", max_chars=MAX_VERSION_ID_CHARS
        )

    return {
        "type": GARAGE_SOURCE_TYPE,
        "bucket": bucket,
        "key": key,
        "version_id": version_id,
    }


def garage_object_identity(identity: Mapping[str, Any]) -> dict[str, Any]:
    """Identity of a Garage object source for fingerprinting (PRD section 5).

    The identity is exactly ``(bucket, key, version_id)``. Nothing about the
    *endpoint* participates: the same object addressed through a different
    endpoint host is still the same object, and including the host would make a
    fingerprint change - and a replay turn into a 409 - the day an operator moves
    Garage. Nothing about the *mode* participates either: switching passthrough
    to relay changes how the bytes are obtained, not which source was requested.
    """
    return {
        "bucket": identity.get("bucket"),
        "key": identity.get("key"),
        "version_id": identity.get("version_id"),
    }


def garage_filename_hint(key: str) -> str | None:
    """Last key segment of a Garage object, for ``jobs.filename`` metadata only.

    Same rule as :func:`url_filename_hint`: it is metadata, never a path. The
    stored input name is always ``source<safe_suffix>``, so a key ending in
    ``../../evil.wav`` can produce at most a ``.wav`` suffix.
    """
    if not isinstance(key, str) or not key:
        return None
    segments = [segment for segment in key.split("/") if segment]
    if not segments:
        return None
    candidate = segments[-1]
    if candidate in (".", "..") or "/" in candidate or "\\" in candidate:
        return None
    return candidate


def garage_presign_host(endpoint: str) -> str:
    """The host of a configured Garage endpoint, lowercased.

    Used as the *only* authority the Garage relay will accept, and as the value
    stored in the public response's ``host`` field (a host name is operator
    configuration, not a secret - the URL and its signature are what must never
    be published).
    """
    from stt_hub import s3_presign

    _scheme, host, _port = s3_presign.parse_endpoint(endpoint)
    return host


@dataclass(frozen=True)
class GarageObjectResult:
    """Outcome of the Garage channel for one job.

    ``identity`` is ``{"type", "bucket", "key", "version_id"}`` and is the whole
    of what the **passthrough** mode persists. ``relative_path``, ``size_bytes``
    and ``sha256`` are only meaningful in **relay** mode and are ``None`` when no
    bytes were downloaded - the type keeps that distinction explicit rather than
    storing a fake empty digest.
    """

    identity: dict[str, Any]
    host: str
    filename_hint: str | None
    relative_path: str | None = None
    size_bytes: int | None = None
    sha256: str | None = None
    safe_suffix: str = ""

    def __post_init__(self) -> None:
        if self.relative_path is not None:
            if self.relative_path.startswith("/") or "\\" in self.relative_path:
                raise ValueError("relative_path must be a relative POSIX path")
        if self.size_bytes is not None and self.size_bytes < 0:
            raise ValueError("size_bytes must not be negative")
        if self.sha256 is not None and len(self.sha256) != 64:
            raise ValueError("sha256 must be a 64-character hex digest")
        if (self.relative_path is None) != (self.sha256 is None):
            raise ValueError("a stored object has both a path and a digest, or neither")

    @property
    def downloaded(self) -> bool:
        """True when the bytes are in facade storage (relay mode only)."""
        return self.relative_path is not None

    def locator(self) -> dict[str, Any]:
        """Locator document stored in ``jobs.source_locator_json``.

        The identity is always present. The local artifact is present only after
        a relay, and even then it is a **relative** path - no absolute path, no
        endpoint, and above all no presigned URL. The URL exists for the duration
        of one download (or, in passthrough mode, not at all in this process).
        """
        locator: dict[str, Any] = dict(self.identity)
        if self.relative_path is not None:
            locator["rel_path"] = self.relative_path
            locator["size_bytes"] = self.size_bytes
            locator["sha256"] = self.sha256
        return locator


def make_presigner(
    *,
    endpoint: str,
    region: str,
    access_key: str,
    secret_key: str,
    session_token: str | None = None,
    path_style: bool = True,
) -> Any:
    """Build the production presigner bound to one Garage configuration.

    Returns a callable ``(bucket, key, expires_in, version_id) -> str``. It is the
    single seam through which the Garage channel reaches credential material, and
    it is created *per call* by the adapter rather than cached globally, so two
    applications in one process (as the tests build) can have different
    credentials and neither can leak into the other.

    The callable closes over the secret; it never returns it, never logs and never
    accepts a caller-supplied endpoint - the endpoint is fixed at construction,
    which is what stops a request from redirecting the signer at another host.
    """
    from stt_hub import s3_presign

    def presign(
        bucket: str, key: str, expires_in: int, version_id: str | None = None
    ) -> str:
        signed = s3_presign.presign_url(
            endpoint=endpoint,
            bucket=bucket,
            key=key,
            region=region,
            access_key=access_key,
            secret_key=secret_key,
            session_token=session_token,
            expires_in=expires_in,
            path_style=path_style,
            version_id=version_id,
        )
        return signed.url

    return presign


def fetch_garage_object(
    *,
    identity: Mapping[str, Any],
    storage_root: str | os.PathLike[str],
    job_id: str,
    mode: str,
    endpoint: str,
    presign: Any,
    presign_ttl_seconds: int,
    max_bytes: int,
    connect_timeout: float,
    total_timeout: float,
    client: Any = None,
) -> GarageObjectResult:
    """Serve one Garage object source in the configured mode.

    ``passthrough`` performs **no I/O at all**: it returns the identity with no
    local artifact, which is what "the facade does not download the object" means
    in practice. The dispatcher presigns later.

    ``relay`` presigns a URL now, downloads it into
    ``inputs/<job_id>/source<suffix>`` with the same streaming copy the URL
    channel uses, and returns the relative path plus the digest.

    Safety invariants of the relay (each has its own test):

    * the URL is the **presigner's own output**; a caller cannot inject a URL
      because no parameter of this function accepts one;
    * the host of that URL must equal the host of the configured endpoint - a
      presigner that answered with a different host (buggy, or injected by a
      hostile test) is refused before a packet is sent;
    * scheme must be http/https and the URL must carry no fragment;
    * redirects are never followed: a 3xx is a ``502 source_unreachable``, and
      ``follow_redirects=False`` is passed per request so an injected client
      cannot re-enable blind following;
    * the configured byte limit and both timeouts apply exactly as for a URL
      source.
    """
    if mode not in ("passthrough", "relay"):
        raise ValueError("mode must be 'passthrough' or 'relay'")

    host = garage_presign_host(endpoint)
    hint = garage_filename_hint(str(identity.get("key") or ""))
    suffix_source = hint or ""
    suffix = safe_suffix(suffix_source)

    if mode == "passthrough":
        # No presign, no download, no file: the identity *is* the deliverable.
        return GarageObjectResult(
            identity=dict(identity),
            host=host,
            filename_hint=hint,
            safe_suffix=suffix,
        )

    if presign is None or not callable(presign):
        raise GaragePresignError("garage presigner is not configured")

    url = _presigned_object_url(
        identity=identity,
        presign=presign,
        presign_ttl_seconds=presign_ttl_seconds,
        expected_host=host,
    )
    return _relay_presigned_object(
        url=url,
        identity=identity,
        storage_root=storage_root,
        job_id=job_id,
        host=host,
        hint=hint,
        suffix=suffix,
        max_bytes=max_bytes,
        connect_timeout=connect_timeout,
        total_timeout=total_timeout,
        client=client,
    )


def _presigned_object_url(
    *,
    identity: Mapping[str, Any],
    presign: Any,
    presign_ttl_seconds: int,
    expected_host: str,
) -> str:
    """Ask the presigner for a URL and verify it is one we are willing to fetch.

    Every failure here is a *facade-side* failure (``GaragePresignError``, public
    ``503``): a client cannot influence it beyond choosing which key to ask for,
    and the presigner's output is the facade's own.
    """
    bucket = str(identity.get("bucket"))
    key = str(identity.get("key"))
    version_id = identity.get("version_id")

    try:
        url = presign(bucket, key, presign_ttl_seconds, version_id)
    except GaragePresignError:
        raise
    except Exception as exc:
        # The exception text can name a credential field or a path; the public
        # message carries only the classification.
        raise GaragePresignError("garage object could not be presigned") from exc

    if not isinstance(url, str) or not url:
        raise GaragePresignError("garage presigner returned no url")

    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise GaragePresignError("garage presigner returned an unparseable url") from exc

    if parsed.scheme.lower() not in ALLOWED_URL_SCHEMES:
        raise GaragePresignError("garage presigner returned a non-http url")
    if parsed.fragment:
        raise GaragePresignError("garage presigner returned a url with a fragment")
    url_host = (parsed.hostname or "").lower()
    if not url_host or url_host != expected_host:
        # The single most important check on this path: the relay fetches what
        # the *configured* endpoint host names, nothing else. It is what keeps
        # this channel from becoming a general-purpose fetcher.
        raise GaragePresignError(
            "garage presigner returned a url for a different host"
        )
    return url


def _relay_presigned_object(
    *,
    url: str,
    identity: Mapping[str, Any],
    storage_root: str | os.PathLike[str],
    job_id: str,
    host: str,
    hint: str | None,
    suffix: str,
    max_bytes: int,
    connect_timeout: float,
    total_timeout: float,
    client: Any,
) -> GarageObjectResult:
    """Stream a **facade-presigned** URL into ``inputs/<job_id>/source<suffix>``.

    Structurally the same copy as :func:`fetch_url`, with one deliberate
    difference: hops are not followed. A Garage object URL is a leaf; a redirect
    from it is either a misconfiguration or an attempt to move the download
    somewhere the facade did not sign for, and the honest answer to both is a
    retryable failure rather than a silent fetch of the destination.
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
    target = inputs_dir / f"source{suffix}"

    try:
        with _presigned_stream(
            url,
            client=client,
            connect_timeout=connect_timeout,
            total_timeout=total_timeout,
            max_bytes=max_bytes,
        ) as response:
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
                    for chunk in _iter_response_chunks(response, max_bytes):
                        size += len(chunk)
                        if size > max_bytes:
                            raise PayloadTooLargeError(
                                f"source exceeds the {max_bytes} byte limit"
                            )
                        digest.update(chunk)
                        handle.write(chunk)
                except OSError as exc:
                    raise _storage_failure(exc, detail="storage write failed") from exc

                if size == 0:
                    raise InvalidSourceError("source is empty")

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
                    raise _storage_failure(exc, detail="could not commit the download") from exc
            except BaseException:
                if handle is not None:
                    try:
                        handle.close()
                    except OSError:
                        pass
                if committed:
                    _unlink_quietly(target)
                _unlink_quietly(part_path)
                raise
    except BaseException:
        _unlink_quietly(part_path)
        raise

    return GarageObjectResult(
        identity=dict(identity),
        host=host,
        filename_hint=hint,
        relative_path=f"{INPUTS_DIRNAME}/{job_id}/source{suffix}",
        size_bytes=size,
        sha256=digest.hexdigest(),
        safe_suffix=suffix,
    )


class _presigned_stream:
    """Context manager yielding one 2xx response for a facade-presigned URL.

    Unlike :class:`_response_stream` there is no redirect loop: a 3xx is a
    failure. The client (when injected) is not closed here - the caller owns it;
    a client built internally is closed on exit.
    """

    def __init__(
        self,
        url: str,
        *,
        client: Any,
        connect_timeout: float,
        total_timeout: float,
        max_bytes: int,
    ) -> None:
        self._url = url
        self._client = client
        self._connect_timeout = connect_timeout
        self._total_timeout = total_timeout
        self._max_bytes = max_bytes
        self._owned: Any = None

    def __enter__(self) -> Any:
        httpx = _httpx()
        timeout = httpx.Timeout(self._total_timeout, connect=self._connect_timeout)
        if self._client is None:
            client = httpx.Client(timeout=timeout, follow_redirects=False)
            self._owned = client
        else:
            client = self._client

        try:
            request = client.build_request("GET", self._url)
            # ``follow_redirects=False`` is passed per request as well as on the
            # constructed client, so an injected client cannot re-enable blind
            # following: this path must fetch exactly what was signed.
            response = client.send(request, stream=True, follow_redirects=False)
            status = int(getattr(response, "status_code", 0))
            if 300 <= status < 400:
                location = response.headers.get("location")
                _close_response(response)
                if location:
                    raise FetchFailedError("garage object redirected")
                raise FetchFailedError("garage object redirected without a location")
            if status < 200 or status >= 300:
                _close_response(response)
                raise FetchFailedError(f"garage object returned HTTP {status}")

            declared = _declared_length(response)
            if declared is not None and declared > self._max_bytes:
                _close_response(response)
                raise PayloadTooLargeError(
                    f"source declares more than the {self._max_bytes} byte limit"
                )
            return response
        except BaseException:
            self._close_owned()
            raise

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self._close_owned()
        return False

    def _close_owned(self) -> None:
        if self._owned is not None:
            try:
                self._owned.close()
            except Exception:  # pragma: no cover - best effort
                pass
            self._owned = None
