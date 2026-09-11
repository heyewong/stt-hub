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
  stored locator carries a *relative* path and the host name only (A15).
"""

from __future__ import annotations

import hashlib
import ipaddress
import os
import re
import socket
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Iterable, Iterator, Mapping, Sequence
from urllib.parse import urljoin, urlsplit, urlunsplit

__all__ = [
    "CHUNK_SIZE",
    "MAX_SUFFIX_CHARS",
    "TMP_DIRNAME",
    "INPUTS_DIRNAME",
    "MAX_SUFFIX_LENGTH",
    "MAX_URL_CHARS",
    "MAX_REDIRECTS",
    "REDIRECT_STATUSES",
    "ALLOWED_URL_SCHEMES",
    "SafeSuffixError",
    "SourceError",
    "PayloadTooLargeError",
    "InvalidSourceError",
    "UnsafeSuffixError",
    "StorageWriteError",
    "UrlNotAllowedError",
    "UrlTooLongError",
    "FetchFailedError",
    "UploadResult",
    "UrlResult",
    "SourceFile",
    "read_chunks",
    "safe_suffix",
    "store_upload",
    "validate_source_url",
    "normalise_source_url",
    "source_url_identity",
    "url_filename_hint",
    "fetch_url",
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
    validated from scratch here.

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

    ``client`` is an injected ``httpx.Client`` (used by tests with an
    ``httpx.MockTransport``); when omitted, a dedicated client is built from the
    two timeouts and closed before returning. The blocking HTTP work happens in
    whatever thread calls this function - never on the event loop, and never
    while a store transaction is open.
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

    current = validate_source_url(url, allowed_hosts=allowed_hosts, resolver=resolver)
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
        with _response_stream(
            current,
            client=client,
            connect_timeout=connect_timeout,
            total_timeout=total_timeout,
            max_bytes=max_bytes,
            allowed_hosts=allowed_hosts,
            max_redirects=max_redirects,
            resolver=resolver,
        ) as (response, final_url):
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
    )


class _response_stream:
    """Context manager yielding ``(response, final_url)`` for one relay.

    Owns the whole "open, follow at most ``max_redirects`` hops, re-validate
    every hop" dance so that :func:`fetch_url` only ever sees a 2xx response or
    an exception. The client (when injected) is *not* closed here - the caller
    owns it; a client built internally is closed on exit.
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

    def __enter__(self) -> tuple[Any, str]:
        httpx = _httpx()
        timeout = httpx.Timeout(self._total_timeout, connect=self._connect_timeout)
        if self._client is None:
            client = httpx.Client(timeout=timeout, follow_redirects=False)
            self._owned = client
        else:
            client = self._client

        current = self._url
        redirects = 0
        try:
            while True:
                # The client is built (or injected) with follow_redirects=False.
                # The flag is also passed explicitly to ``send`` so an injected
                # client *cannot* re-enable blind redirect following: every hop
                # must come back through this loop, where it is validated.
                request = client.build_request("GET", current)
                response = self._send(client, request)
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
                    # Full re-validation of the hop: scheme, userinfo, allowlist
                    # and every resolved address, exactly as for the original.
                    current = validate_source_url(
                        current, allowed_hosts=self._allowed_hosts, resolver=self._resolver
                    )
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

    def _send(self, client: Any, request: Any) -> Any:
        httpx = _httpx()
        try:
            # ``follow_redirects=False`` is passed per call, so the SSRF
            # re-validation in the caller is not bypassable by a client whose
            # own configuration enables redirect following.
            return client.send(request, stream=True, follow_redirects=False)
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
    """Close a streamed response we are not going to read."""
    close = getattr(response, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # pragma: no cover - best effort
            pass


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
