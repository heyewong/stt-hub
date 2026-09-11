"""SigV4 query-string presigning for the Garage object channel (WP3 part 2, A05).

Two kinds of assertion live here and they are deliberately kept apart:

* **Structure.** The pieces the specification fixes - the canonical request's
  exact shape, the ``X-Amz-Expires``/date formats, which parameters enter the
  canonical query, that ``versionId`` is signed, that ``/`` survives in a key,
  that a special character is encoded, that a session token appears (and does not
  appear) - are asserted against the *specification's own wording*, restated in
  the test module, not against whatever the implementation happens to print.
* **Vector conformance.** The signature arithmetic is checked against the
  published **AWS SigV4 test suite** (``aws-sig-v4-test-suite``, Apache-2.0).
  Those vectors pin fixed credentials, a fixed date, a fixed request and the
  expected signature, so a self-consistent but wrong implementation cannot pass.

**No network and no credential.** Every key in this file is the suite's published
public example key, and every value is sent to a pure function. Nothing here
resolves a name, opens a socket, reads the environment or touches the filesystem
(``tests/conftest.py`` blocks the egress points for the whole suite anyway).

The vector literals are stored as they were fetched, and the fetch itself is
recorded in ``docs/evidence/m1/wp3.md`` (WP3 part 2) with the repository, the
file paths and the observed values.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
import socket
from datetime import datetime, timezone
from urllib.parse import parse_qsl, urlsplit

import pytest

from stt_hub import s3_presign
from stt_hub.s3_presign import (
    ALGORITHM,
    MAX_EXPIRES_SECONDS,
    UNSIGNED_PAYLOAD,
    PresignError,
    build_canonical_request,
    build_string_to_sign,
    parse_endpoint,
    presign_url,
    quote_key,
    signing_key,
)

# --------------------------------------------------------------------------- #
# Published AWS values (the suite's fixed, non-secret example credential)
# --------------------------------------------------------------------------- #

#: The credentials the AWS SigV4 test suite publishes. They are an example key
#: pair that authorises nothing anywhere; they exist so a signature can be
#: reproduced without a secret of our own.
AWS_EXAMPLE_ACCESS_KEY = "AKIDEXAMPLE"
AWS_EXAMPLE_SECRET_KEY = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"
AWS_EXAMPLE_HOST = "example.amazonaws.com"
AWS_EXAMPLE_REGION = "us-east-1"
AWS_EXAMPLE_SERVICE = "service"
AWS_EXAMPLE_DATE = "20150830T123600Z"
AWS_EXAMPLE_DATE_STAMP = "20150830"
AWS_EXAMPLE_SCOPE = f"{AWS_EXAMPLE_DATE_STAMP}/{AWS_EXAMPLE_REGION}/{AWS_EXAMPLE_SERVICE}/aws4_request"

#: ``hex(sha256(b""))`` - the payload hash the header-signed vectors use.
EMPTY_PAYLOAD_HASH = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

#: The official vectors used below. ``case`` -> (request path, canonical query,
#: expected canonical request, expected string to sign, expected signature).
#:
#: ``creq``/``sts`` are included because the intermediate documents are where a
#: signature implementation actually goes wrong (a stray newline, an unsorted
#: query, an un-normalised path). Expected values were read from
#: ``aws-sig-v4-test-suite/<group>/<case>.{creq,sts,authz}``.
OFFICIAL_VECTORS = {
    "get-vanilla": {
        "path": "/",
        "query": "",
        "creq": (
            "GET\n/\n\n"
            "host:example.amazonaws.com\n"
            "x-amz-date:20150830T123600Z\n\n"
            "host;x-amz-date\n"
            f"{EMPTY_PAYLOAD_HASH}"
        ),
        "sts": (
            "AWS4-HMAC-SHA256\n"
            "20150830T123600Z\n"
            f"{AWS_EXAMPLE_SCOPE}\n"
            "bb579772317eb040ac9ed261061d46c1f17a8133879d6129b6e1c25292927e63"
        ),
        "authz": (
            "AWS4-HMAC-SHA256 "
            "Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, "
            "SignedHeaders=host;x-amz-date, "
            "Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        ),
        "signature": "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
    },
    "get-unreserved": {
        # Every unreserved character, unencoded - the vector that pins exactly
        # which characters a canonical URI must leave alone.
        "path": "/-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz",
        "query": "",
        "creq": (
            "GET\n"
            "/-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz\n\n"
            "host:example.amazonaws.com\n"
            "x-amz-date:20150830T123600Z\n\n"
            "host;x-amz-date\n"
            f"{EMPTY_PAYLOAD_HASH}"
        ),
        "sts": (
            "AWS4-HMAC-SHA256\n"
            "20150830T123600Z\n"
            f"{AWS_EXAMPLE_SCOPE}\n"
            "6a968768eefaa713e2a6b16b589a8ea192661f098f37349f4e2c0082757446f9"
        ),
        "signature": "07ef7494c76fa4850883e2b006601f940f8a34d404d0cfa977f52a65bbf5f24f",
    },
    "get-utf8": {
        # A non-ASCII path, i.e. the percent-encoding rule for UTF-8.
        "path": "/%E1%88%B4",
        "query": "",
        "creq": (
            "GET\n"
            "/%E1%88%B4\n\n"
            "host:example.amazonaws.com\n"
            "x-amz-date:20150830T123600Z\n\n"
            "host;x-amz-date\n"
            f"{EMPTY_PAYLOAD_HASH}"
        ),
        "sts": (
            "AWS4-HMAC-SHA256\n"
            "20150830T123600Z\n"
            f"{AWS_EXAMPLE_SCOPE}\n"
            "2a0a97d02205e45ce2e994789806b19270cfbbb0921b278ccf58f5249ac42102"
        ),
        "signature": "8318018e0b0f223aa2bbf98705b62bb787dc9c0e678f255a891fd03141be5d85",
    },
    "get-space": {
        # A literal space in the path: must become ``%20``, never ``+``.
        "path": "/example%20space/",
        "query": "",
        "creq": (
            "GET\n"
            "/example%20space/\n\n"
            "host:example.amazonaws.com\n"
            "x-amz-date:20150830T123600Z\n\n"
            "host;x-amz-date\n"
            f"{EMPTY_PAYLOAD_HASH}"
        ),
        "sts": (
            "AWS4-HMAC-SHA256\n"
            "20150830T123600Z\n"
            f"{AWS_EXAMPLE_SCOPE}\n"
            "63ee75631ed7234ae61b5f736dfc7754cdccfedbff4b5128a915706ee9390d86"
        ),
        "signature": "652487583200325589f1fba4c7e578f72c47cb61beeca81406b39ddec1366741",
    },
    "get-vanilla-query-order-key-case": {
        # ``Param2`` before ``Param1`` on the wire; the canonical form sorts them,
        # which is the rule that makes ``?b=2&a=1`` and ``?a=1&b=2`` one request.
        "path": "/",
        "query": "Param1=value1&Param2=value2",
        "creq": (
            "GET\n"
            "/\n"
            "Param1=value1&Param2=value2\n"
            "host:example.amazonaws.com\n"
            "x-amz-date:20150830T123600Z\n\n"
            "host;x-amz-date\n"
            f"{EMPTY_PAYLOAD_HASH}"
        ),
        "sts": (
            "AWS4-HMAC-SHA256\n"
            "20150830T123600Z\n"
            f"{AWS_EXAMPLE_SCOPE}\n"
            "816cd5b414d056048ba4f7c5386d6e0533120fb1fcfa93762cf0fc39e2cf19e0"
        ),
        "signature": "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500",
    },
}

#: Placeholders for the facade's own Garage tests. None of these is a real
#: credential, endpoint or object; ``.invalid`` is reserved by RFC 2606/6761.
GARAGE_ENDPOINT = "garage.invalid:3900"
GARAGE_BUCKET = "audio-bucket"
GARAGE_ACCESS_KEY = "<garage-fixture-key-a>"
GARAGE_SECRET_KEY = "placeholder-secret-key-material"
GARAGE_SESSION_TOKEN = "PLACEHOLDER-SESSION-TOKEN"
FIXED_NOW = datetime(2026, 9, 11, 12, 0, 0, tzinfo=timezone.utc)

_SIGNATURE_RE = re.compile(r"^[0-9a-f]{64}$")


def _authz_for_vector(case: str) -> str:
    """Rebuild the ``Authorization`` header the vector expects (header signing)."""
    vector = OFFICIAL_VECTORS[case]
    return (
        f"{ALGORITHM} Credential={AWS_EXAMPLE_ACCESS_KEY}/{AWS_EXAMPLE_SCOPE}, "
        f"SignedHeaders=host;x-amz-date, "
        f"Signature={vector['signature']}"
    )


# --------------------------------------------------------------------------- #
# Official AWS test vectors (end-to-end signature comparison)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("case", sorted(OFFICIAL_VECTORS))
def test_the_official_vector_canonical_request_matches_byte_for_byte(case: str) -> None:
    """Our canonical-request builder reproduces ``<case>.creq`` exactly.

    This is the assertion that catches the classic failures: a trailing newline
    after the payload hash, a missing blank line before ``SignedHeaders``, an
    unsorted query string.
    """
    vector = OFFICIAL_VECTORS[case]
    assert (
        build_canonical_request(
            method="GET",
            canonical_uri=vector["path"],
            canonical_query=vector["query"],
            # The suite's vectors are *header* signed: they sign ``host`` and
            # ``x-amz-date``. The facade's own presigner signs ``host`` only,
            # because a query-signed URL carries the date as a parameter; passing
            # the vector's second header here is what lets the generic shape be
            # compared against the published document.
            host_header=AWS_EXAMPLE_HOST,
            payload_hash=EMPTY_PAYLOAD_HASH,
            extra_headers={"x-amz-date": AWS_EXAMPLE_DATE},
        )
        == vector["creq"]
    )


@pytest.mark.parametrize("case", sorted(OFFICIAL_VECTORS))
def test_the_official_vector_string_to_sign_matches(case: str) -> None:
    """... and ``<case>.sts``, including the sha256 of the canonical request."""
    vector = OFFICIAL_VECTORS[case]
    assert (
        build_string_to_sign(
            amz_date=AWS_EXAMPLE_DATE,
            scope=AWS_EXAMPLE_SCOPE,
            canonical_request=vector["creq"],
        )
        == vector["sts"]
    )


@pytest.mark.parametrize("case", sorted(OFFICIAL_VECTORS))
def test_the_official_vector_signature_matches(case: str) -> None:
    """The end-to-end check: our signing key + string-to-sign -> the vector's signature.

    The comparison is against the **published** signature (also restated in the
    vector's ``authz`` line), so a self-consistent-but-wrong implementation
    cannot pass. The derived signing key is asserted separately below.
    """
    vector = OFFICIAL_VECTORS[case]
    key = signing_key(
        secret_key=AWS_EXAMPLE_SECRET_KEY,
        date_stamp=AWS_EXAMPLE_DATE_STAMP,
        region=AWS_EXAMPLE_REGION,
        service=AWS_EXAMPLE_SERVICE,
    )
    signature = hmac.new(
        key, vector["sts"].encode("utf-8"), hashlib.sha256
    ).hexdigest()
    assert signature == vector["signature"]
    assert _SIGNATURE_RE.match(signature)
    # The vector's own ``Authorization`` line is what the signature is normally
    # compared against, so it is rebuilt here rather than trusted as text.
    assert f"Signature={signature}" in _authz_for_vector(case)


def test_the_derived_signing_key_is_the_four_round_hmac_chain() -> None:
    """The signing key is derived, not used raw - restated independently here.

    ``AWS4`` || secret, then date, region, service, ``aws4_request``. Written out
    longhand so the assertion does not simply re-run the implementation.
    """
    expected = ("AWS4" + AWS_EXAMPLE_SECRET_KEY).encode()
    for message in (
        AWS_EXAMPLE_DATE_STAMP,
        AWS_EXAMPLE_REGION,
        AWS_EXAMPLE_SERVICE,
        "aws4_request",
    ):
        expected = hmac.new(expected, message.encode(), hashlib.sha256).digest()
    assert (
        signing_key(
            secret_key=AWS_EXAMPLE_SECRET_KEY,
            date_stamp=AWS_EXAMPLE_DATE_STAMP,
            region=AWS_EXAMPLE_REGION,
            service=AWS_EXAMPLE_SERVICE,
        )
        == expected
    )


def test_a_wrong_secret_does_not_reproduce_the_official_signature() -> None:
    """Negative control: the vector really is pinning the secret.

    Without this, a signing routine that ignored the secret (or used a constant)
    would pass the vectors above only if it also happened to match by accident -
    and this makes that possibility visible instead of assumed.
    """
    vector = OFFICIAL_VECTORS["get-vanilla"]
    key = signing_key(
        secret_key=AWS_EXAMPLE_SECRET_KEY + "-not-the-secret",
        date_stamp=AWS_EXAMPLE_DATE_STAMP,
        region=AWS_EXAMPLE_REGION,
        service=AWS_EXAMPLE_SERVICE,
    )
    signature = hmac.new(
        key, vector["sts"].encode("utf-8"), hashlib.sha256
    ).hexdigest()
    assert signature != vector["signature"]


# --------------------------------------------------------------------------- #
# Canonical request structure (asserted against the specification's wording)
# --------------------------------------------------------------------------- #


def _presign(**overrides: object) -> s3_presign.PresignedUrl:
    values: dict[str, object] = {
        "endpoint": GARAGE_ENDPOINT,
        "bucket": GARAGE_BUCKET,
        "key": "recordings/clip.wav",
        "region": "garage",
        "access_key": GARAGE_ACCESS_KEY,
        "secret_key": GARAGE_SECRET_KEY,
        "expires_in": 900,
        "path_style": True,
        "now": FIXED_NOW,
    }
    values.update(overrides)
    return presign_url(**values)  # type: ignore[arg-type]


def _query(url: str) -> dict[str, str]:
    return dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))


def test_the_presigned_url_shape_is_algorithm_credential_date_expires_host_signature() -> None:
    signed = _presign()
    parsed = urlsplit(signed.url)
    query = _query(signed.url)

    assert parsed.scheme == "http"
    assert parsed.netloc == GARAGE_ENDPOINT
    assert parsed.path == f"/{GARAGE_BUCKET}/recordings/clip.wav"
    assert parsed.fragment == ""

    # Exactly the documented parameter set, and the signature is last so the
    # signed portion is a prefix of the query.
    assert set(query) == {
        "X-Amz-Algorithm",
        "X-Amz-Credential",
        "X-Amz-Date",
        "X-Amz-Expires",
        "X-Amz-SignedHeaders",
        "X-Amz-Signature",
    }
    assert query["X-Amz-Algorithm"] == ALGORITHM
    assert query["X-Amz-Credential"] == f"{GARAGE_ACCESS_KEY}/20260911/garage/s3/aws4_request"
    assert query["X-Amz-Date"] == "20260911T120000Z"
    assert query["X-Amz-Expires"] == "900"
    assert query["X-Amz-SignedHeaders"] == "host"
    # The signature is a lowercase hex sha256 and nothing else.
    assert _SIGNATURE_RE.match(query["X-Amz-Signature"])
    assert signed.url.endswith("&X-Amz-Signature=" + query["X-Amz-Signature"])


def test_the_presigned_query_is_canonically_sorted_before_the_signature() -> None:
    """Sorted-by-name canonical query, with the signature appended after it."""
    for url in (
        _presign().url,
        _presign(version_id="v-1").url,
        _presign(session_token=GARAGE_SESSION_TOKEN).url,
        _presign(version_id="v-1", session_token=GARAGE_SESSION_TOKEN).url,
    ):
        signed_part = url.split("&X-Amz-Signature=", 1)[0].split("?", 1)[1]
        names = [pair.split("=", 1)[0] for pair in signed_part.split("&")]
        assert names == sorted(names), (names, url)


def test_the_canonical_query_is_sorted_independently_of_insertion_order() -> None:
    """The sort is load-bearing, not a coincidence of how the dict is built.

    ``presign_url`` happens to insert its parameters in an already-sorted order,
    so a test that only inspects a signed URL cannot tell whether the query was
    sorted or merely *is* sorted. Two things follow, and both are asserted here:

    * ``_query_string`` itself must sort, so the property survives a future
      parameter being inserted in the middle (which is how ``versionId`` is
      added); and
    * the *same* parameter set must produce the *same* signature regardless of
      mapping order, because a canonical query that depended on insertion order
      would make the signature depend on Python dict behaviour.
    """
    forward = {"X-Amz-Algorithm": ALGORITHM, "X-Amz-Date": "20150830T123600Z", "versionId": "v-1"}
    backward = {"versionId": "v-1", "X-Amz-Date": "20150830T123600Z", "X-Amz-Algorithm": ALGORITHM}
    assert s3_presign._query_string(forward) == s3_presign._query_string(backward)
    # Byte-order sort, which is what SigV4 specifies: uppercase ``X`` (0x58)
    # sorts before lowercase ``v`` (0x76), so ``versionId`` comes last - and a
    # case-insensitive sort would produce a signature the server cannot verify.
    assert s3_presign._query_string(forward) == (
        "X-Amz-Algorithm=" + ALGORITHM + "&X-Amz-Date=20150830T123600Z&versionId=v-1"
    )
    # A parameter inserted *between* the existing ones would otherwise appear in
    # the wrong place; this is the case a signed-URL-only assertion cannot see.
    middle = {"X-Amz-Algorithm": ALGORITHM, "Aaa": "1", "X-Amz-Date": "20150830T123600Z"}
    assert s3_presign._query_string(middle).startswith("Aaa=1&X-Amz-Algorithm=")


def test_expires_and_date_formats_are_the_documented_ones() -> None:
    """``X-Amz-Date`` is ISO-8601 basic (``YYYYMMDDTHHMMSSZ``) and Expires an int."""
    signed = _presign(expires_in=60)
    query = _query(signed.url)
    assert re.fullmatch(r"\d{8}T\d{6}Z", query["X-Amz-Date"])
    assert query["X-Amz-Expires"] == "60"
    assert signed.signed_at == "20260911T120000Z"
    assert signed.expires_at == datetime(2026, 9, 11, 12, 1, tzinfo=timezone.utc)
    assert signed.expires_in == 60


@pytest.mark.parametrize("expires_in", [1, 900, MAX_EXPIRES_SECONDS])
def test_expires_accepts_the_documented_range(expires_in: int) -> None:
    assert _query(_presign(expires_in=expires_in).url)["X-Amz-Expires"] == str(expires_in)


@pytest.mark.parametrize("expires_in", [0, -1, MAX_EXPIRES_SECONDS + 1, True, 1.5, "900"])
def test_expires_outside_the_range_is_refused(expires_in: object) -> None:
    """A TTL outside 1s..7d is a configuration bug, not a signing input."""
    with pytest.raises(PresignError):
        _presign(expires_in=expires_in)


# --------------------------------------------------------------------------- #
# Key and query encoding (the S3-specific rules)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "key",
    [
        "clip.wav",
        "recordings/clip.wav",
        "a/b/c/d.wav",
        "deep/nested/2026/09/11/clip.wav",
    ],
)
def test_a_slash_in_the_key_is_never_percent_encoded(key: str) -> None:
    """``/`` separates key segments: ``%2F`` would address a different object."""
    signed = _presign(key=key)
    assert urlsplit(signed.url).path == f"/{GARAGE_BUCKET}/{key}"
    assert "%2F" not in signed.url
    assert "%2f" not in signed.url


def test_virtual_host_style_moves_the_bucket_into_the_host() -> None:
    signed = _presign(path_style=False)
    parsed = urlsplit(signed.url)
    assert parsed.netloc == f"{GARAGE_BUCKET}.{GARAGE_ENDPOINT}"
    assert parsed.path == "/recordings/clip.wav"
    # Same bucket, same key, different addressing: the signatures must differ,
    # because the host header and the canonical URI both changed.
    assert (
        _query(signed.url)["X-Amz-Signature"]
        != _query(_presign(path_style=True).url)["X-Amz-Signature"]
    )


def test_path_style_and_virtual_host_are_both_valid_signatures() -> None:
    """Both modes produce a well-formed url with a hex signature and no leak."""
    for path_style in (True, False):
        signed = _presign(path_style=path_style)
        assert _SIGNATURE_RE.match(_query(signed.url)["X-Amz-Signature"])
        assert GARAGE_SECRET_KEY not in signed.url


@pytest.mark.parametrize(
    "key,expected_path",
    [
        ("a b.wav", "/audio-bucket/a%20b.wav"),
        ("a+b.wav", "/audio-bucket/a%2Bb.wav"),
        ("a&b.wav", "/audio-bucket/a%26b.wav"),
        ("a?b.wav", "/audio-bucket/a%3Fb.wav"),
        ("a=b.wav", "/audio-bucket/a%3Db.wav"),
        ("a#b.wav", "/audio-bucket/a%23b.wav"),
        ("a%b.wav", "/audio-bucket/a%25b.wav"),
        ("naïve.wav", "/audio-bucket/na%C3%AFve.wav"),
    ],
)
def test_special_characters_in_a_key_are_percent_encoded(
    key: str, expected_path: str
) -> None:
    """Encoding is UTF-8 percent-encoding, never ``+`` and never raw."""
    signed = _presign(key=key)
    assert urlsplit(signed.url).path == expected_path
    assert "+" not in urlsplit(signed.url).path


def test_a_slash_in_a_key_is_preserved_even_next_to_encoded_characters() -> None:
    """The S3 rule and the encoding rule are independent and both hold."""
    signed = _presign(key="a b/c d/e.wav")
    assert urlsplit(signed.url).path == f"/{GARAGE_BUCKET}/a%20b/c%20d/e.wav"


def test_the_unreserved_set_survives_encoding_untouched() -> None:
    """The RFC 3986 unreserved set round-trips, which is exactly the vector's rule."""
    unreserved = "-._~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    assert quote_key(unreserved) == unreserved


def test_the_key_is_not_path_normalised() -> None:
    """S3 is the documented exception: ``a//b`` and ``a/./b`` are literal keys.

    The AWS suite's own ``normalize-path.txt`` records this, and normalising here
    would silently fetch an object other than the one the client named.
    """
    for key in ("a//b.wav", "a/./b.wav", "a/../b.wav"):
        assert quote_key(key) == key
        assert urlsplit(_presign(key=key).url).path == f"/{GARAGE_BUCKET}/{key}"


# --------------------------------------------------------------------------- #
# versionId and session token
# --------------------------------------------------------------------------- #


def test_version_id_enters_the_canonical_query() -> None:
    """``versionId`` is signed, so a URL for one version cannot read another."""
    without = _presign()
    with_version = _presign(version_id="v-1")
    query = _query(with_version.url)
    assert query["versionId"] == "v-1"
    # It is part of the signed portion (`versionId` < `X-Amz-*`? no: sorted
    # case-sensitively, uppercase sorts before lowercase, so it is last).
    signed_part = with_version.url.split("&X-Amz-Signature=", 1)[0]
    assert "versionId=v-1" in signed_part
    assert _query(without.url).get("versionId") is None
    assert _query(without.url)["X-Amz-Signature"] != query["X-Amz-Signature"]


def test_a_changed_version_id_changes_the_signature() -> None:
    first = _query(_presign(version_id="v-1").url)["X-Amz-Signature"]
    second = _query(_presign(version_id="v-2").url)["X-Amz-Signature"]
    assert first != second


def test_a_version_id_is_percent_encoded_like_any_other_query_value() -> None:
    """A space becomes ``%20``; ``/`` is left alone, as in every query value.

    ``/`` is a legal character inside a query value (RFC 3986 ``query``), and
    encoding it as ``%2F`` while the server decodes it back would be a needless
    difference from the raw form S3 itself emits. What matters is that the
    encoding is *applied consistently* to the canonical query, so the signature
    covers the same bytes the client sends.
    """
    query = _query(_presign(version_id="v 1/x").url)
    assert query["versionId"] == "v 1/x"
    assert "versionId=v%201/x" in _presign(version_id="v 1/x").url
    assert "v%201/x" in _presign(version_id="v 1/x").url


def test_without_a_version_id_no_version_parameter_is_emitted() -> None:
    assert "versionId" not in _presign(version_id=None).url


@pytest.mark.parametrize("version_id", ["", 0, [], {}])
def test_an_empty_or_non_string_version_id_is_refused(version_id: object) -> None:
    with pytest.raises(PresignError):
        _presign(version_id=version_id)


def test_a_session_token_appears_in_the_url_and_is_signed() -> None:
    without = _presign(session_token=None)
    with_token = _presign(session_token=GARAGE_SESSION_TOKEN)
    assert "X-Amz-Security-Token" not in without.url
    assert _query(without.url).get("X-Amz-Security-Token") is None

    assert _query(with_token.url)["X-Amz-Security-Token"] == GARAGE_SESSION_TOKEN
    assert "X-Amz-Security-Token=" in with_token.url
    # Adding the token changes the signature: a presigned URL signed with
    # temporary credentials cannot be replayed without the token.
    assert (
        _query(without.url)["X-Amz-Signature"]
        != _query(with_token.url)["X-Amz-Signature"]
    )


def test_changing_a_session_token_changes_the_signature() -> None:
    first = _query(_presign(session_token="token-a").url)["X-Amz-Signature"]
    second = _query(_presign(session_token="token-b").url)["X-Amz-Signature"]
    assert first != second


# --------------------------------------------------------------------------- #
# Endpoint handling
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "endpoint,expected",
    [
        ("garage.invalid", ("http", "garage.invalid", None)),
        ("garage.invalid:3900", ("http", "garage.invalid", 3900)),
        ("http://garage.invalid", ("http", "garage.invalid", None)),
        ("http://garage.invalid:3900", ("http", "garage.invalid", 3900)),
        ("https://garage.invalid:3900/", ("https", "garage.invalid", 3900)),
        ("https://GARAGE.invalid", ("https", "garage.invalid", None)),
    ],
)
def test_endpoint_forms_that_are_accepted(
    endpoint: str, expected: tuple[str, str, int | None]
) -> None:
    assert parse_endpoint(endpoint) == expected


@pytest.mark.parametrize(
    "endpoint",
    [
        "",
        "   ",
        "ftp://garage.invalid",
        "file:///etc/passwd",
        "http://user:secret@garage.invalid",
        "http://garage.invalid/path",
        "http://garage.invalid?x=1",
        "http://garage.invalid#frag",
        "http://garage.invalid:notaport",
    ],
)
def test_endpoint_forms_that_are_refused(endpoint: str) -> None:
    with pytest.raises(PresignError):
        parse_endpoint(endpoint)


def test_a_non_default_port_enters_the_host_header() -> None:
    """A port that is not the scheme default is part of the signed host."""
    signed = _presign(endpoint="garage.invalid:3900")
    parsed = urlsplit(signed.url)
    assert parsed.netloc == "garage.invalid:3900"


def test_a_default_port_is_dropped_from_the_authority() -> None:
    """Signing ``:80`` would produce a signature the server cannot verify."""
    signed = _presign(endpoint="http://garage.invalid:80")
    assert urlsplit(signed.url).netloc == "garage.invalid"


def test_the_https_scheme_is_preserved_in_the_url() -> None:
    signed = _presign(endpoint="https://garage.invalid:3900")
    assert urlsplit(signed.url).scheme == "https"


# --------------------------------------------------------------------------- #
# Refusals and credential hygiene
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    "overrides",
    [
        {"bucket": ""},
        {"bucket": None},
        {"bucket": "a/b"},
        {"bucket": "a?b"},
        {"bucket": "a#b"},
        {"key": ""},
        {"key": None},
        {"key": "/leading-slash"},
        {"access_key": ""},
        {"access_key": None},
        {"secret_key": ""},
        {"secret_key": None},
        {"method": "PUT"},
        {"method": "DELETE"},
    ],
)
def test_invalid_presign_inputs_are_refused(overrides: dict[str, object]) -> None:
    with pytest.raises(PresignError):
        _presign(**overrides)


def test_no_secret_appears_in_the_url_or_in_the_repr() -> None:
    """The secret key is never in the URL; the session token is, so it is redacted."""
    signed = _presign(session_token=GARAGE_SESSION_TOKEN)
    assert GARAGE_SECRET_KEY not in signed.url
    assert GARAGE_SECRET_KEY not in repr(signed)
    assert GARAGE_SESSION_TOKEN not in repr(signed)
    assert "<redacted>" in repr(signed)
    # What *is* safe to publish: the host and the lifetime.
    assert signed.host == "garage.invalid"
    assert "garage.invalid" in repr(signed)


def test_the_presigner_writes_nothing_to_the_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A15: signing is pure - no log line, and therefore nothing to leak into one."""
    caplog.set_level(logging.DEBUG)
    signed = _presign(session_token=GARAGE_SESSION_TOKEN, version_id="v-1")
    assert caplog.records == []
    assert caplog.text == ""
    assert signed.url  # the call really happened


def test_presigning_touches_no_socket_and_no_environment(monkeypatch) -> None:
    """The whole path is arithmetic: it cannot reach the network even by accident.

    ``conftest`` already replaces the socket egress points for the suite; this
    asserts the specific claim, so a future refactor that started resolving the
    endpoint would fail here rather than in an unrelated test.
    """

    def explode(*args: object, **kwargs: object) -> None:
        raise AssertionError("presigning must not touch the network")

    monkeypatch.setattr(socket, "getaddrinfo", explode)
    monkeypatch.setattr(socket, "create_connection", explode)
    signed = _presign()
    assert _SIGNATURE_RE.match(_query(signed.url)["X-Amz-Signature"])


def test_a_signature_is_stable_for_the_same_inputs() -> None:
    """Determinism: the same object and the same second sign identically."""
    assert _presign().url == _presign().url


def test_a_signature_changes_with_region_bucket_and_key() -> None:
    base = _query(_presign().url)["X-Amz-Signature"]
    assert base != _query(_presign(region="other-region").url)["X-Amz-Signature"]
    assert base != _query(_presign(bucket="other-bucket").url)["X-Amz-Signature"]
    assert base != _query(_presign(key="recordings/other.wav").url)["X-Amz-Signature"]


def test_the_payload_hash_is_the_unsigned_payload_literal() -> None:
    """Query signing cannot know the body, so both sides use ``UNSIGNED-PAYLOAD``."""
    assert UNSIGNED_PAYLOAD == "UNSIGNED-PAYLOAD"
    signed = _presign()
    canonical = build_canonical_request(
        method="GET",
        canonical_uri=urlsplit(signed.url).path,
        canonical_query=signed.url.split("?", 1)[1].split("&X-Amz-Signature=", 1)[0],
        host_header=urlsplit(signed.url).netloc,
        payload_hash=UNSIGNED_PAYLOAD,
    )
    assert canonical.endswith(UNSIGNED_PAYLOAD)
    assert EMPTY_PAYLOAD_HASH not in canonical
