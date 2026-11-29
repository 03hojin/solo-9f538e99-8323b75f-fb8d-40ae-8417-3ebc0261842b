from app.sip import (
    SipMessage,
    build_request,
    build_response,
    digest_response,
    parse_digest_challenge,
)


def _invite() -> SipMessage:
    return build_request(
        method="INVITE",
        uri="sip:101@127.0.0.1:5090",
        from_uri="sip:drill@127.0.0.1",
        to_uri="sip:101@127.0.0.1:5090",
        call_id="call-1",
        cseq=7,
        contact="sip:drill@127.0.0.1:5080",
        local_host="127.0.0.1",
        local_port=5080,
        branch="z9hG4bKabc",
        from_tag="ftag",
        body=b"v=0\r\n",
    )


def test_wire_roundtrip() -> None:
    raw = _invite().to_bytes()
    assert raw.startswith(b"INVITE sip:101@127.0.0.1:5090 SIP/2.0\r\n")
    assert raw.endswith(b"v=0\r\n")
    parsed = SipMessage.parse(raw)
    assert parsed.method == "INVITE"
    assert parsed.get("call-id") == "call-1"
    assert parsed.cseq == 7
    assert parsed.cseq_method == "INVITE"
    assert parsed.from_tag == "ftag"
    assert parsed.top_via_branch == "z9hG4bKabc"
    assert parsed.body == b"v=0\r\n"


def test_response_mirrors_transaction_headers() -> None:
    invite = _invite()
    response = build_response(
        code=180,
        reason="Ringing",
        request=invite,
        local_host="127.0.0.1",
        local_port=5090,
        to_tag="stale",
        received=("127.0.0.1", 5080),
    )
    parsed = SipMessage.parse(response.to_bytes())
    assert parsed.status_code == 180
    assert parsed.get("Call-ID") == "call-1"
    assert parsed.get("CSeq") == "7 INVITE"
    assert parsed.to_tag == "stale"
    assert "received=127.0.0.1" in (parsed.get("Via") or "")


def test_content_length_trims_trailing_bytes() -> None:
    raw = _invite().to_bytes() + b"garbage"
    parsed = SipMessage.parse(raw)
    assert parsed.body == b"v=0\r\n"


def test_digest_response_matches_rfc2617_example() -> None:
    value = digest_response(
        username="Mufasa",
        password="Circle Of Life",
        realm="testrealm@host.com",
        nonce="dcd98b7102dd2f0e8b11d0f600bfb0c093",
        method="GET",
        uri="/dir/index.html",
        qop="auth",
        nc="00000001",
        cnonce="0a4f113b",
    )
    assert 'response="6629fae49393a05397450978507c4ef1"' in value


def test_parse_challenge() -> None:
    params = parse_digest_challenge(
        'Digest realm="drill", nonce="abc", qop="auth", algorithm=MD5'
    )
    assert params == {
        "realm": "drill",
        "nonce": "abc",
        "qop": "auth",
        "algorithm": "MD5",
    }
