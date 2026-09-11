"""S3-style **SigV4 query-string presigning** (WP3 part 2, PRD section 4.2).

This module exists for exactly one job: turn ``(bucket, key, version_id)`` into a
short-lived, read-only URL that the execution plane can fetch, so the facade does
not have to download a Garage object at all (PRD section 4.2: "facade 默认从
Garage 生成短期 presigned URL 并作为 ``audio_url`` 直通 Nyralei").

Design constraints, and why they are met the way they are:

* **Standard library only.** No ``boto3``, no ``botocore``, no S3 client. The
  whole signing algorithm is HMAC-SHA256 over four derived keys - implementing it
  is a few dozen lines of hashing and formatting, while a signing library would
  add a large dependency (and its own retry/credential machinery) to a facade
  whose whole point is being thin. Nothing here reads a credential, opens a
  socket or touches a filesystem.
* **Injection.** :func:`presign_url` is a plain function and the caller supplies
  the credential material, so a test can presign with obvious placeholder keys
  without any environment variable and without any network. The Garage adapter
  in ``source_adapters`` calls it through this seam.
* **No credential ever escapes.** The signature is derived from the secret key
  but is not the secret key; the emitted URL carries the *access key id* (which
  is a public identifier by design) and never the secret, the session token's
  contents are carried only inside the URL, and nothing in this module logs,
  returns or stores a secret. The caller keeps the URL itself out of every log
  and database row (see ``source_adapters`` and the A15 tests).

Correctness is not asserted against this implementation's own output: the
canonical-request and string-to-sign builders are exercised against the published
AWS SigV4 test vectors (``tests/server/test_garage_presign.py``), which contain
fixed keys and fixed expected signatures.

The two S3-specific rules that differ from the generic SigV4 examples are
implemented deliberately:

1. **``/`` is not percent-encoded in an object key.** S3 treats the key as a path
   and the canonical URI is ``/<bucket>/<key>`` with ``/`` preserved; encoding it
   as ``%2F`` would address a different object. Every other character outside the
   RFC 3986 unreserved set is percent-encoded.
2. **The URI path is not normalised.** The AWS test suite's own
   ``normalize-path.txt`` records that S3 is the exception to path normalisation:
   an object literally named ``a//b`` must be requested as ``/bucket/a//b``.
"""

from __future__ import annotations

import hashlib
import hmac
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping
from urllib.parse import quote, urlsplit

__all__ = [
    "ALGORITHM",
    "UNSIGNED_PAYLOAD",
    "EMPTY_SHA256",
    "MAX_EXPIRES_SECONDS",
    "MIN_EXPIRES_SECONDS",
    "PresignError",
    "PresignedUrl",
    "presign_url",
    "build_canonical_request",
    "build_string_to_sign",
    "signing_key",
    "quote_key",
]

#: The only signing algorithm this facade implements (SigV4, header/query form).
ALGORITHM = "AWS4-HMAC-SHA256"

#: Payload hash used by SigV4 *query* signing. Unlike header signing, a presigned
#: GET cannot know the body hash at signing time - the server must be free to
#: stream - so the literal ``UNSIGNED-PAYLOAD`` is the value both sides use.
UNSIGNED_PAYLOAD = "UNSIGNED-PAYLOAD"

#: sha256 of the empty string. Kept as a named constant because the header-signed
#: test vectors compare against it.
EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()

#: ``X-Amz-Expires`` bounds. AWS rejects a presigned URL outside 1 second ..
#: 7 days (604800 s); enforcing the same bound here turns a configuration
#: mistake into a start-up/validation error instead of an upstream 403.
MIN_EXPIRES_SECONDS = 1
MAX_EXPIRES_SECONDS = 604800

#: Characters that are *not* percent-encoded in a canonical URI or query. This is
#: the RFC 3986 unreserved set; ``/`` is added by the key encoder below.
_UNRESERVED = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~"
)


class PresignError(ValueError):
    """A presign request could not be satisfied (bad input or bad credential).

    The message names the *field* that is wrong and never echoes a credential,
    an endpoint or an object key: a presign failure surfaces to an operator log
    and, indirectly, to a ``503`` body.
    """


@dataclass(frozen=True)
class PresignedUrl:
    """One presigned read-only URL plus the metadata needed to reason about it.

    ``url`` is the **only** secret-bearing member: it authorises a read of the
    object until ``expires_at``. ``scope`` and ``host`` are safe summaries (the
    host is already configuration), while ``url`` must never be logged, stored in
    a database column, echoed in an HTTP response or put in a metric label.
    """

    url: str
    host: str
    expires_at: datetime
    expires_in: int
    #: ``YYYYMMDDTHHMMSSZ`` - the signing time, for diagnostics that must not
    #: include the URL itself.
    signed_at: str

    def __repr__(self) -> str:  # pragma: no cover - exercised through tests
        # The default dataclass repr would print the signed URL, which is a
        # credential. This override is the reason the dataclass exists at all.
        return (
            f"PresignedUrl(host={self.host!r}, expires_in={self.expires_in!r}, "
            f"expires_at={self.expires_at.isoformat()!r}, url=<redacted>)"
        )


def quote_key(value: str, *, keep_slashes: bool = True) -> str:
    """Percent-encode ``value`` for a canonical URI (or query value).

    Only the RFC 3986 unreserved set survives. ``keep_slashes`` is the S3 rule:
    an object key is a path, so ``/`` separates key segments and encoding it as
    ``%2F`` would address a *different* object. A query **value** uses the same
    alphabet (``/`` is legal raw inside a query value, and S3's own presigned
    URLs leave it alone).
    """
    safe = "/-._~" if keep_slashes else "-._~"
    return quote(value, safe=safe, encoding="utf-8")


def _canonical_uri(path_style: bool, bucket: str, key: str) -> str:
    """``/<bucket>/<key>`` (path-style) or ``/<key>`` (virtual-host)."""
    if path_style:
        return "/" + bucket + "/" + quote_key(key)
    return "/" + quote_key(key)


def _host_header(host: str, port: int | None, scheme: str, *, signed: bool) -> str:
    """The ``Host`` value for the canonical request.

    A non-default port is part of the host header (and therefore part of the
    signature); a default port is omitted, which is what an HTTP client does on
    the wire, so signing it would produce a signature the server cannot verify.
    """
    default = 443 if scheme == "https" else 80
    if port is None or port == default:
        # An IPv6 literal keeps its brackets.
        return host if ":" not in host or host.startswith("[") else f"[{host}]"
    return f"{host}:{port}"


def build_canonical_request(
    *,
    method: str,
    canonical_uri: str,
    canonical_query: str,
    host_header: str,
    payload_hash: str,
    extra_headers: Mapping[str, str] | None = None,
) -> str:
    """Assemble the SigV4 canonical request document.

    The shape is fixed by the specification and the AWS test vectors: method,
    canonical URI, canonical query string, one canonical header line per signed
    header (lowercased name, trimmed value) in sorted-name order, a blank line,
    the semicolon-joined signed-header list, and the payload hash. The final line
    has **no** trailing newline - a trailing ``\\n`` changes the signature.

    ``extra_headers`` exists so the *generic* SigV4 shape can be exercised against
    the AWS suite's header-signed vectors, which sign ``host`` **and**
    ``x-amz-date``. This facade's own presigner never uses it: a query-signed URL
    signs ``host`` alone (the timestamp and credential are query parameters, not
    headers), and keeping the production call site free of extra headers is what
    makes ``X-Amz-SignedHeaders=host`` true by construction rather than by a
    convention someone has to remember.
    """
    headers: dict[str, str] = {"host": host_header}
    for name, value in (extra_headers or {}).items():
        headers[str(name).lower()] = str(value).strip()
    names = sorted(headers)
    return "\n".join(
        [method, canonical_uri, canonical_query]
        + [f"{name}:{headers[name]}" for name in names]
        + ["", ";".join(names), payload_hash]
    )


def build_string_to_sign(
    *, amz_date: str, scope: str, canonical_request: str
) -> str:
    """The string that is actually signed: algorithm, time, scope, creq hash."""
    return "\n".join(
        [
            ALGORITHM,
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )


def signing_key(
    *, secret_key: str, date_stamp: str, region: str, service: str
) -> bytes:
    """Derive the SigV4 signing key: four chained HMAC-SHA256 rounds.

    ``AWS4`` + secret, then the date, the region and the service, then the
    literal ``aws4_request``. Deriving a per-day/per-region key is what limits
    the blast radius of a leaked signature.
    """
    key = ("AWS4" + secret_key).encode("utf-8")
    for message in (date_stamp, region, service, "aws4_request"):
        key = hmac.new(key, message.encode("utf-8"), hashlib.sha256).digest()
    return key


def _query_string(params: Mapping[str, str]) -> str:
    """Canonical query string: parameters sorted by encoded name then value.

    ``versionId`` is just another parameter here, which is exactly why it must be
    signed - a URL that authorises ``key`` but not ``key?versionId=v1`` would let
    a client read a different version of the same object.
    """
    encoded = sorted(
        (quote_key(str(name), keep_slashes=True), quote_key(str(value)))
        for name, value in params.items()
    )
    return "&".join(f"{name}={value}" for name, value in encoded)


def parse_endpoint(endpoint: str) -> tuple[str, str, int | None]:
    """Split a configured Garage endpoint into ``(scheme, host, port)``.

    Accepts ``host``, ``host:port`` or a full ``http(s)://host[:port]`` URL with
    an optional trailing slash. Anything else - a path, a query, userinfo, a
    scheme other than http/https - is refused, because a presigned URL must be
    constructed from an endpoint the operator configured exactly.
    """
    if not isinstance(endpoint, str) or not endpoint.strip():
        raise PresignError("garage endpoint must be a non-empty string")
    text = endpoint.strip()
    if "://" not in text:
        text = "http://" + text
    parsed = urlsplit(text)
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https"):
        raise PresignError("garage endpoint scheme must be http or https")
    if "@" in (parsed.netloc or ""):
        raise PresignError("garage endpoint must not carry userinfo")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise PresignError("garage endpoint must not carry a path, query or fragment")
    host = parsed.hostname
    if not host:
        raise PresignError("garage endpoint must include a host")
    try:
        port = parsed.port
    except ValueError as exc:
        raise PresignError("garage endpoint port is not valid") from exc
    return scheme, host.lower(), port


def presign_url(
    *,
    endpoint: str,
    bucket: str,
    key: str,
    region: str,
    access_key: str,
    secret_key: str,
    session_token: str | None = None,
    expires_in: int = 900,
    path_style: bool = True,
    version_id: str | None = None,
    now: datetime | None = None,
    method: str = "GET",
) -> PresignedUrl:
    """Build a presigned, read-only URL for one object.

    ``now`` is injectable so tests get a deterministic ``X-Amz-Date`` and so the
    signing time can be asserted exactly; production passes ``None`` and gets the
    current UTC time.

    The returned URL's query carries, in canonical (sorted) order,
    ``X-Amz-Algorithm``, ``X-Amz-Credential``, ``X-Amz-Date``, ``X-Amz-Expires``,
    ``X-Amz-SignedHeaders``, optionally ``X-Amz-Security-Token``, optionally
    ``versionId``, and finally ``X-Amz-Signature``. The signature is computed
    over every parameter *except* itself.
    """
    if method != "GET":
        # The facade only ever needs to read an object; refusing anything else
        # keeps "presign" from becoming a generic write credential generator.
        raise PresignError("only GET presigning is supported")
    if not isinstance(bucket, str) or not bucket:
        raise PresignError("bucket must be a non-empty string")
    if any(char in bucket for char in "/?#"):
        raise PresignError("bucket must not contain '/', '?' or '#'")
    if not isinstance(key, str) or not key:
        raise PresignError("key must be a non-empty string")
    if key.startswith("/"):
        raise PresignError("key must not start with '/'")
    if not isinstance(access_key, str) or not access_key:
        raise PresignError("access key is required")
    if not isinstance(secret_key, str) or not secret_key:
        raise PresignError("secret key is required")
    if isinstance(expires_in, bool) or not isinstance(expires_in, int):
        raise PresignError("expires_in must be an integer number of seconds")
    if not (MIN_EXPIRES_SECONDS <= expires_in <= MAX_EXPIRES_SECONDS):
        raise PresignError(
            f"expires_in must be between {MIN_EXPIRES_SECONDS} and {MAX_EXPIRES_SECONDS} seconds"
        )
    if version_id is not None:
        if not isinstance(version_id, str) or not version_id:
            raise PresignError("version_id must be a non-empty string when it is set")

    scheme, host, port = parse_endpoint(endpoint)
    region = region if isinstance(region, str) and region else "garage"

    moment = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    amz_date = moment.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = moment.strftime("%Y%m%d")
    scope = f"{date_stamp}/{region}/s3/aws4_request"

    host_header = _host_header(host, port, scheme, signed=True)
    if path_style:
        authority = host_header
        canonical_uri = _canonical_uri(True, bucket, key)
    else:
        # Virtual-host style: the bucket is a DNS label in front of the endpoint
        # host, so it must be a legal label (dots are legal in a bucket name).
        authority = f"{bucket}.{host_header}"
        canonical_uri = _canonical_uri(False, bucket, key)

    params: dict[str, str] = {
        "X-Amz-Algorithm": ALGORITHM,
        "X-Amz-Credential": f"{access_key}/{scope}",
        "X-Amz-Date": amz_date,
        "X-Amz-Expires": str(expires_in),
        "X-Amz-SignedHeaders": "host",
    }
    if session_token:
        # Temporary credentials: the token is part of the signature, so a URL
        # signed with one cannot be replayed without it (or with a different one).
        params["X-Amz-Security-Token"] = session_token
    if version_id is not None:
        params["versionId"] = version_id

    canonical_query = _query_string(params)
    canonical_request = build_canonical_request(
        method="GET",
        canonical_uri=canonical_uri,
        canonical_query=canonical_query,
        host_header=host_header,
        payload_hash=UNSIGNED_PAYLOAD,
    )
    string_to_sign = build_string_to_sign(
        amz_date=amz_date, scope=scope, canonical_request=canonical_request
    )
    signature = hmac.new(
        signing_key(
            secret_key=secret_key, date_stamp=date_stamp, region=region, service="s3"
        ),
        string_to_sign.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()

    query = f"{canonical_query}&X-Amz-Signature={signature}"
    url = f"{scheme}://{authority}{canonical_uri}?{query}"
    return PresignedUrl(
        url=url,
        host=host,
        expires_at=moment.replace(microsecond=0)
        + _seconds(expires_in),
        expires_in=expires_in,
        signed_at=amz_date,
    )


def _seconds(count: int) -> Any:
    """``timedelta`` built lazily so the module keeps a single ``datetime`` import."""
    from datetime import timedelta

    return timedelta(seconds=count)
