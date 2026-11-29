"""Minimal SIP message construction and parsing (RFC 3261 subset used here).

Only what the drill needs: request/response line, headers with folding,
Content-Length framed bodies, and digest authentication of 401/407
challenges made simple enough to reproduce deterministically.
"""

from __future__ import annotations

import hashlib
import secrets
import time
import uuid
from dataclasses import dataclass, field

CRLF = "\r\n"

# Header names compared case-insensitively; keep the canonical casing here.
CANONICAL_HEADERS = {
    "via": "Via",
    "from": "From",
    "to": "To",
    "call-id": "Call-ID",
    "cseq": "CSeq",
    "contact": "Contact",
    "max-forwards": "Max-Forwards",
    "content-type": "Content-Type",
    "content-length": "Content-Length",
    "user-agent": "User-Agent",
    "allow": "Allow",
    "supported": "Supported",
    "expires": "Expires",
    "www-authenticate": "WWW-Authenticate",
    "proxy-authenticate": "Proxy-Authenticate",
    "authorization": "Authorization",
    "proxy-authorization": "Proxy-Authorization",
    "reason": "Reason",
    "record-route": "Record-Route",
    "route": "Route",
}


def new_call_id(host: str = "drill.local") -> str:
    return f"{uuid.uuid4().hex}@{host}"


def new_branch() -> str:
    return "z9hG4bK" + secrets.token_hex(8)


def new_tag() -> str:
    return secrets.token_hex(6)


def new_cseq() -> int:
    return int(time.time()) % 2147483647 or 1


@dataclass
class SipMessage:
    start_line: str
    headers: list[tuple[str, str]] = field(default_factory=list)
    body: bytes = b""

    # -- construction -------------------------------------------------------
    @classmethod
    def request(cls, method: str, uri: str) -> "SipMessage":
        return cls(f"{method} {uri} SIP/2.0")

    @classmethod
    def response(cls, code: int, reason: str, request: "SipMessage") -> "SipMessage":
        return cls(f"SIP/2.0 {code} {reason}")

    # -- header access ------------------------------------------------------
    def get(self, name: str, default: str | None = None) -> str | None:
        target = name.lower()
        values = [value for key, value in self.headers if key.lower() == target]
        return values[0] if values else default

    def get_all(self, name: str) -> list[str]:
        target = name.lower()
        return [value for key, value in self.headers if key.lower() == target]

    def set(self, name: str, value: str) -> "SipMessage":
        self.remove(name)
        self.headers.append((CANONICAL_HEADERS.get(name.lower(), name), value))
        return self

    def add(self, name: str, value: str) -> "SipMessage":
        self.headers.append((CANONICAL_HEADERS.get(name.lower(), name), value))
        return self

    def remove(self, name: str) -> None:
        target = name.lower()
        self.headers = [
            (key, value) for key, value in self.headers if key.lower() != target
        ]

    @property
    def method(self) -> str | None:
        parts = self.start_line.split()
        if len(parts) >= 3 and parts[2].startswith("SIP/"):
            return parts[0]
        return None

    @property
    def status_code(self) -> int | None:
        parts = self.start_line.split()
        if len(parts) >= 3 and parts[0].startswith("SIP/"):
            try:
                return int(parts[1])
            except ValueError:
                return None
        return None

    @property
    def cseq(self) -> int | None:
        value = self.get("CSeq")
        if not value:
            return None
        pieces = value.split()
        try:
            return int(pieces[0])
        except (ValueError, IndexError):
            return None

    @property
    def cseq_method(self) -> str | None:
        value = self.get("CSeq")
        if not value:
            return None
        pieces = value.split()
        return pieces[1] if len(pieces) > 1 else None

    @property
    def from_tag(self) -> str | None:
        return _tag_of(self.get("From"))

    @property
    def to_tag(self) -> str | None:
        return _tag_of(self.get("To"))

    @property
    def top_via_branch(self) -> str | None:
        via = self.get("Via")
        if not via:
            return None
        for piece in via.split(";"):
            piece = piece.strip()
            if piece.lower().startswith("branch="):
                return piece.split("=", 1)[1].strip()
        return None

    # -- wire ---------------------------------------------------------------
    def to_bytes(self) -> bytes:
        lines = [self.start_line]
        lines.extend(f"{key}: {value}" for key, value in self.headers)
        head = CRLF.join(lines) + CRLF + CRLF
        return head.encode("utf-8") + self.body

    @classmethod
    def parse(cls, data: bytes) -> "SipMessage":
        if not data:
            raise ValueError("empty SIP message")
        try:
            head, _, body = data.partition(b"\r\n\r\n")
        except ValueError as exc:  # pragma: no cover - defensive
            raise ValueError("malformed SIP message") from exc
        lines = head.decode("utf-8", errors="replace").split("\r\n")
        if not lines or not lines[0].strip():
            raise ValueError("missing SIP start line")
        message = cls(start_line=lines[0].strip())
        pending = ""
        for raw in lines[1:]:
            if raw.startswith((" ", "\t")) and message.headers:
                key, value = message.headers[-1]
                message.headers[-1] = (key, f"{value} {raw.strip()}")
                continue
            if not raw.strip():
                continue
            if ":" not in raw:
                raise ValueError(f"bad header line: {raw!r}")
            key, value = raw.split(":", 1)
            message.headers.append((pending or key.strip(), value.strip()))
        length_header = message.get("Content-Length")
        if length_header is not None:
            try:
                length = int(length_header)
            except ValueError as exc:
                raise ValueError("bad Content-Length") from exc
            message.body = body[:length]
        else:
            message.body = body
        return message

    def summary(self) -> dict:
        return {
            "start_line": self.start_line,
            "headers": [[key, value] for key, value in self.headers],
            "body": self.body.decode("utf-8", errors="replace"),
        }


def _tag_of(header_value: str | None) -> str | None:
    if not header_value:
        return None
    for piece in header_value.split(";"):
        piece = piece.strip()
        if piece.startswith("tag="):
            return piece.split("=", 1)[1].strip()
    return None


def build_request(
    *,
    method: str,
    uri: str,
    from_uri: str,
    to_uri: str,
    call_id: str,
    cseq: int,
    contact: str | None,
    local_host: str,
    local_port: int,
    branch: str,
    from_tag: str,
    to_tag: str | None = None,
    transport: str = "UDP",
    extra_headers: list[tuple[str, str]] | None = None,
    body: bytes = b"",
) -> SipMessage:
    message = SipMessage.request(method, uri)
    message.add(
        "Via",
        f"SIP/2.0/{transport} {local_host}:{local_port};branch={branch};rport",
    )
    from_header = f"<{from_uri}>;tag={from_tag}"
    to_header = f"<{to_uri}>"
    if to_tag:
        to_header += f";tag={to_tag}"
    message.add("From", from_header)
    message.add("To", to_header)
    message.add("Call-ID", call_id)
    message.add("CSeq", f"{cseq} {method}")
    if contact:
        message.add("Contact", f"<{contact}>")
    message.add("Max-Forwards", "70")
    message.add("User-Agent", "sip-hunt-drill/1.0")
    message.add("Allow", "INVITE, ACK, CANCEL, BYE, OPTIONS")
    for key, value in extra_headers or []:
        message.add(key, value)
    if body:
        message.add("Content-Type", "application/sdp")
    message.set("Content-Length", str(len(body)))
    message.body = body
    return message


def build_response(
    *,
    code: int,
    reason: str,
    request: SipMessage,
    local_host: str,
    local_port: int,
    to_tag: str | None = None,
    contact: str | None = None,
    extra_headers: list[tuple[str, str]] | None = None,
    body: bytes = b"",
    received: tuple[str, int] | None = None,
) -> SipMessage:
    message = SipMessage.response(code, reason, request)
    # Echo every Via in order, adding received/rport the way a UAS would.
    for index, via in enumerate(request.get_all("Via")):
        if index == 0:
            via = _with_received_rport(via, received)
        message.add("Via", via)
    from_value = request.get("From") or ""
    to_value = request.get("To") or ""
    if to_tag and "tag=" not in to_value:
        to_value = f"{to_value};tag={to_tag}"
    message.add("From", from_value)
    message.add("To", to_value)
    if request.get("Call-ID"):
        message.add("Call-ID", request.get("Call-ID") or "")
    if request.get("CSeq"):
        message.add("CSeq", request.get("CSeq") or "")
    if contact:
        message.add("Contact", f"<{contact}>")
    message.add("User-Agent", "sip-hunt-drill/1.0")
    for key, value in extra_headers or []:
        message.add(key, value)
    if body:
        message.add("Content-Type", "application/sdp")
    message.set("Content-Length", str(len(body)))
    message.body = body
    return message


def _with_received_rport(via: str, received: tuple[str, int] | None) -> str:
    """Echo a Via the way a UAS does: add received and fill in bare rport."""
    if received is not None:
        host, port = received
        via = via.replace(";rport", f";rport={port}", 1)
        if ";received=" not in via:
            via += f";received={host}"
        return via
    if ";received=" not in via:
        via += ";received=127.0.0.1"
    return via


def digest_response(
    *, username: str, password: str, realm: str, nonce: str, method: str, uri: str, qop: str | None = None, nc: str = "00000001", cnonce: str | None = None, algorithm: str = "MD5", opaque: str | None = None,
) -> str:
    """RFC 2617 response parameter (MD5 / MD5-sess), good enough for UAS checks."""
    ha1 = hashlib.md5(f"{username}:{realm}:{password}".encode()).hexdigest()
    if algorithm.lower() == "md5-sess":
        cnonce = cnonce or secrets.token_hex(8)
        ha1 = hashlib.md5(f"{ha1}:{nonce}:{cnonce}".encode()).hexdigest()
    ha2 = hashlib.md5(f"{method}:{uri}".encode()).hexdigest()
    if qop:
        cnonce = cnonce or secrets.token_hex(8)
        digest = hashlib.md5(
            f"{ha1}:{nonce}:{nc}:{cnonce}:{qop}:{ha2}".encode()
        ).hexdigest()
        return (
            f'Digest username="{username}", realm="{realm}", nonce="{nonce}", '
            f'uri="{uri}", response="{digest}", qop={qop}, nc={nc}, '
            f'cnonce="{cnonce}", algorithm={algorithm}'
        )
    digest = hashlib.md5(f"{ha1}:{nonce}:{ha2}".encode()).hexdigest()
    return (
        f'Digest username="{username}", realm="{realm}", nonce="{nonce}", '
        f'uri="{uri}", response="{digest}", algorithm={algorithm}'
    )


def parse_digest_challenge(header_value: str) -> dict[str, str]:
    value = header_value.strip()
    if value.lower().startswith("digest "):
        value = value[len("digest "):]
    params: dict[str, str] = {}
    for piece in value.split(","):
        if "=" not in piece:
            continue
        key, val = piece.split("=", 1)
        params[key.strip().lower()] = val.strip().strip('"')
    return params
