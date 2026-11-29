"""One hunt-drill call: real SIP legs, sample extensions and signaling trace.

Two transports are supported for the outbound caller side:

* direct mode - the caller talks to every sample phone over UDP itself (the
  original drill);
* trunk mode  - every caller message goes over one real TCP connection to a
  :class:`~app.trunk.SipTrunk`, which relays to the phones over UDP.  The TCP
  link may be torn down once mid-drill; the drill queues undelivered messages,
  reconciles INVITEs against what the trunk actually forwarded, and resumes
  the same plan after reconnect.
"""

from __future__ import annotations

import asyncio
import secrets
from dataclasses import dataclass
from datetime import datetime, timezone

from .planner import Plan, RingSlot
from .sip import (
    SipMessage,
    build_request,
    build_response,
    new_branch,
    new_call_id,
    new_tag,
)
from .trunk import SipTrunk, TcpCallerLink, TrunkConfig

BEHAVIOR_NO_ANSWER = "no_answer"
BEHAVIOR_ANSWER = "answer"
BEHAVIOR_ANSWER_ON_CANCEL = "answer_on_cancel"
BEHAVIORS = (BEHAVIOR_NO_ANSWER, BEHAVIOR_ANSWER, BEHAVIOR_ANSWER_ON_CANCEL)

NO_ANSWER_GRACE_SECONDS = 2.5
HANGUP_GRACE_SECONDS = 2.0
OUTAGE_WAIT_LIMIT_SECONDS = 60.0


@dataclass(frozen=True)
class PhoneSpec:
    extension: str
    ring_seconds: int
    behavior: str
    answer_after_seconds: int | None = None


@dataclass
class Leg:
    """One outbound INVITE (one branch) to one sample extension."""

    slot: RingSlot
    phone: "SamplePhone"
    call_id: str
    branch: str
    from_tag: str
    cseq: int
    status: str = "scheduled"
    invite_sent_at: float | None = None
    # Whether an INVITE for this leg is known to have crossed the trunk/UDP
    # socket.  Reconciled after a TCP outage.
    invite_delivered: bool = False
    invite_redelivered: bool = False
    cancel_sent_at: float | None = None
    answer_at: float | None = None
    bye_sent_at: float | None = None
    final_code: int | None = None
    remote_tag: str | None = None
    contact_uri: str | None = None
    answered: bool = False
    ack_sent: bool = False
    terminal: bool = False
    twoxx_handled: bool = False


def _sdp(host: str, port: int, session_id: int) -> bytes:
    return (
        "v=0\r\n"
        f"o=drill {session_id} {session_id} IN IP4 {host}\r\n"
        "s=SIP Hunt Drill\r\n"
        f"c=IN IP4 {host}\r\n"
        "t=0 0\r\n"
        f"m=audio {port} RTP/AVP 0\r\n"
        "a=sendrecv\r\n"
    ).encode("ascii")


class SamplePhone:
    """A local UAS standing in for one extension.

    Behaviours:
      * ``no_answer``         - rings, replies 200 to CANCEL, 487 to INVITE.
      * ``answer``            - answers the INVITE after ``answer_after_seconds``.
      * ``answer_on_cancel``  - races the caller: the CANCEL triggers a 200 OK
                                for the still-pending INVITE.
    """

    def __init__(self, drill: "Drill", spec: PhoneSpec, host: str) -> None:
        self.drill = drill
        self.spec = spec
        self.extension = spec.extension
        self.host = host
        self.transport: asyncio.DatagramTransport | None = None
        self.port: int | None = None
        self.state = "idle"
        self.in_call = False
        self.answered = False
        self.dialed = False
        self.ring_started_at: float | None = None
        self.ring_observed: float | None = None
        # Number of times this phone actually started ringing.  An INVITE
        # retransmission repeats the last response and must not increment it.
        self.ring_count = 0
        self.answer_task: asyncio.TimerHandle | None = None
        self.invite_msg: SipMessage | None = None
        self.cancel_msg: SipMessage | None = None
        self.caller_addr: tuple[str, int] | None = None
        self.to_tag: str | None = None
        self.call_id: str | None = None
        self.cseq: int | None = None
        self.last_response: SipMessage | None = None
        self.media_port = 40000 + secrets.randbelow(20000)
        self._closed = False

    @property
    def uri(self) -> str:
        return f"sip:{self.extension}@{self.host}:{self.port}"

    @property
    def contact_uri(self) -> str:
        return self.uri

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self.transport, _ = await loop.create_datagram_endpoint(
            lambda: _PhoneProtocol(self), local_addr=(self.host, 0)
        )
        sockname = self.transport.get_extra_info("sockname")
        self.port = sockname[1]

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self.answer_task is not None:
            self.answer_task.cancel()
        if self.transport is not None:
            self.transport.close()

    # -- UDP -----------------------------------------------------------------
    def on_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            message = SipMessage.parse(data)
        except ValueError:
            self.drill.note(f"malformed SIP from {addr[0]}:{addr[1]}")
            return
        self.drill.record("received", message, self.extension, addr)
        method = message.method
        if method == "INVITE":
            self._on_invite(message, addr)
        elif method == "CANCEL":
            self._on_cancel(message, addr)
        elif method == "ACK":
            self._on_ack(message)
        elif method == "BYE":
            self._on_bye(message, addr)
        elif method == "OPTIONS":
            self._send_response(
                build_response(
                    code=200,
                    reason="OK",
                    request=message,
                    local_host=self.host,
                    local_port=self.port or 0,
                    to_tag=new_tag(),
                    received=addr,
                )
            )

    def _send(self, message: SipMessage) -> None:
        if self.transport is None or self.caller_addr is None:
            return
        self.transport.sendto(message.to_bytes(), self.caller_addr)
        self.drill.record("sent", message, self.extension, self.caller_addr)

    def _send_response(
        self,
        response: SipMessage,
        *,
        record: bool = True,
        extra_headers: list[tuple[str, str]] | None = None,
        body: bytes = b"",
    ) -> None:
        if extra_headers:
            for key, value in extra_headers:
                response.add(key, value)
        if body:
            response.set("Content-Type", "application/sdp")
            response.set("Content-Length", str(len(body)))
            response.body = body
        self.last_response = response
        self._send(response)

    def _response(
        self,
        request: SipMessage,
        code: int,
        reason: str,
        *,
        body: bytes = b"",
        extra_headers: list[tuple[str, str]] | None = None,
    ) -> SipMessage:
        return build_response(
            code=code,
            reason=reason,
            request=request,
            local_host=self.host,
            local_port=self.port or 0,
            to_tag=self.to_tag,
            contact=self.contact_uri,
            extra_headers=extra_headers,
            body=body,
            received=self.caller_addr,
        )

    # -- INVITE transaction --------------------------------------------------
    def _on_invite(self, message: SipMessage, addr: tuple[str, int]) -> None:
        call_id = message.get("Call-ID")
        cseq = message.cseq
        if (
            self.call_id == call_id
            and self.cseq == cseq
            and self.last_response is not None
        ):
            # INVITE retransmission: repeat the latest response.
            self._send(self.last_response)
            return
        self.call_id = call_id
        self.cseq = cseq
        self.invite_msg = message
        self.caller_addr = addr
        self.to_tag = new_tag()
        self.dialed = True
        self.answered = False
        self.state = "ringing"
        self.ring_count += 1
        self.ring_started_at = self.drill.relative_now()
        self.ring_observed = None
        self._send(self._response(message, 180, "Ringing"))
        if self.spec.behavior == BEHAVIOR_ANSWER:
            delay = float(self.spec.answer_after_seconds or 0)
            loop = asyncio.get_running_loop()
            self.answer_task = loop.call_later(delay, self._answer)
            self.drill.note(
                f"{self.extension}: will answer in {delay:g}s unless cancelled"
            )
        elif self.spec.behavior == BEHAVIOR_ANSWER_ON_CANCEL:
            self.drill.note(f"{self.extension}: will answer when CANCEL arrives")
        else:
            self.drill.note(f"{self.extension}: configured not to answer")

    def _answer(self) -> None:
        self.answer_task = None
        if self.state != "ringing" or self.invite_msg is None:
            return
        self.answered = True
        self.state = "answered"
        self.ring_observed = self._elapsed_since_ring()
        self.drill.note(f"{self.extension}: answered INVITE after ringing")
        self._send(
            self._response(
                self.invite_msg,
                200,
                "OK",
                body=_sdp(self.host, self.media_port, self.media_port + 1),
            )
        )

    def _on_cancel(self, message: SipMessage, addr: tuple[str, int]) -> None:
        if self.invite_msg is None or message.get("Call-ID") != self.call_id:
            self._send(
                build_response(
                    code=481,
                    reason="Call/Transaction Does Not Exist",
                    request=message,
                    local_host=self.host,
                    local_port=self.port or 0,
                    received=addr,
                )
            )
            return
        if self.state not in ("ringing", "answered"):
            self._send(self._response(message, 481, "Call/Transaction Does Not Exist"))
            return
        if self.answer_task is not None:
            self.answer_task.cancel()
            self.answer_task = None
        self.ring_observed = self._elapsed_since_ring()
        # 200 for the CANCEL transaction first; then the INVITE outcome.
        self._send(self._response(message, 200, "OK"))
        if self.spec.behavior == BEHAVIOR_ANSWER_ON_CANCEL and self.state == "ringing":
            self.drill.note(
                f"{self.extension}: CANCEL arrived, answering the pending INVITE (race)"
            )
            self.answered = True
            self.state = "answered"
            self._send(
                self._response(
                    self.invite_msg,
                    200,
                    "OK",
                    body=_sdp(self.host, self.media_port, self.media_port + 1),
                )
            )
        else:
            self.state = "cancelled"
            self._send(self._response(self.invite_msg, 487, "Request Terminated"))

    def _on_ack(self, message: SipMessage) -> None:
        if (
            self.answered
            and message.cseq == self.cseq
            and message.get("Call-ID") == self.call_id
        ):
            self.state = "in_call"
            self.in_call = True
            self.drill.note(f"{self.extension}: ACK received, call established")
        # ACK for a non-2xx final response needs no reply.

    def _on_bye(self, message: SipMessage, addr: tuple[str, int]) -> None:
        if message.get("Call-ID") != self.call_id or self.state not in (
            "answered",
            "in_call",
        ):
            self._send(self._response(message, 481, "Call/Transaction Does Not Exist"))
            return
        self._send(self._response(message, 200, "OK"))
        self.state = "ended"
        self.in_call = False
        self.drill.note(f"{self.extension}: BYE received, call ended")

    def _elapsed_since_ring(self) -> float | None:
        if self.ring_started_at is None:
            return None
        return round(self.drill.relative_now() - self.ring_started_at, 3)

    def snapshot(self) -> dict:
        return {
            "extension": self.extension,
            "phone_port": self.port,
            "behavior": self.spec.behavior,
            "configured_ring_seconds": self.spec.ring_seconds,
            "answer_after_seconds": self.spec.answer_after_seconds,
            "state": self.state,
            "still_in_call": self.in_call,
            "dialed": self.dialed,
            "answered": self.answered,
            "ring_count": self.ring_count,
            "ring_seconds_observed": self.ring_observed,
            "call_id": self.call_id,
        }


class _PhoneProtocol(asyncio.DatagramProtocol):
    def __init__(self, phone: SamplePhone) -> None:
        self.phone = phone

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.phone.on_datagram(data, addr)


class _CallerProtocol(asyncio.DatagramProtocol):
    def __init__(self, drill: "Drill") -> None:
        self.drill = drill

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.drill.on_caller_datagram(data, addr)


class Drill:
    """Coordinates the plan, sample phones and the real UDP call legs."""

    def __init__(
        self,
        drill_id: str,
        specs: list[PhoneSpec],
        plan: Plan,
        host: str = "127.0.0.1",
        trunk_config: TrunkConfig | None = None,
    ) -> None:
        self.drill_id = drill_id
        self.specs = specs
        self.plan = plan
        self.host = host
        self.trunk_config = trunk_config
        self.trunk_mode = trunk_config is not None
        self.created_at = datetime.now(timezone.utc)
        self.status = "created"
        self.connected_extension: str | None = None
        self.winner: Leg | None = None
        self.legs: dict[str, Leg] = {}
        self.phones: dict[str, SamplePhone] = {}
        self.signaling: list[dict] = []
        self.notes: list[dict] = []
        self.caller_transport: asyncio.DatagramTransport | None = None
        self.caller_port: int | None = None
        self.trunk: SipTrunk | None = None
        self.tcp_link: TcpCallerLink | None = None
        # Outbound messages that never made it across the TCP link, replayed in
        # FIFO order once the connection is restored.
        self._pending_outbound: list[tuple[Leg, SipMessage]] = []
        # Authoritative Call-IDs the trunk actually forwarded over UDP,
        # delivered in-band by the trunk after every (re)connection.
        self._trunk_forwarded: set[str] = set()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.t0: float = 0.0
        self._winner = asyncio.Event()
        self.done = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._closed = False
        self._seq = 0

    # -- lifecycle -----------------------------------------------------------
    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.t0 = self.loop.time()
        if self.trunk_mode:
            self.trunk = SipTrunk(self.trunk_config, host=self.host)
            await self.trunk.start()
            self.tcp_link = TcpCallerLink(
                self.host,
                self.trunk.tcp_port or 0,
                on_frame=self.on_trunk_tcp_frame,
                on_restored=self._on_link_restored,
                on_recon=self._on_trunk_recon,
            )
            await self.tcp_link.start()
            self.caller_port = self.tcp_link.local_port
            for spec in self.specs:
                phone = SamplePhone(self, spec, self.host)
                await phone.start()
                self.phones[spec.extension] = phone
        else:
            self.caller_transport, _ = await self.loop.create_datagram_endpoint(
                lambda: _CallerProtocol(self), local_addr=(self.host, 0)
            )
            self.caller_port = self.caller_transport.get_extra_info("sockname")[1]
            for spec in self.specs:
                phone = SamplePhone(self, spec, self.host)
                await phone.start()
                self.phones[spec.extension] = phone
        for slot in self.plan.slots:
            phone = self.phones[slot.extension]
            self.legs[slot.extension] = Leg(
                slot=slot,
                phone=phone,
                call_id=new_call_id(self.host),
                branch=new_branch(),
                from_tag=new_tag(),
                cseq=1,
            )
        self.status = "running"
        self._task = asyncio.create_task(self._run(), name=f"drill-{self.drill_id}")

    async def stop(self) -> None:
        self._closed = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
        for phone in self.phones.values():
            phone.close()
        if self.tcp_link is not None:
            await self.tcp_link.close()
        if self.trunk is not None:
            await self.trunk.close()
        if self.caller_transport is not None:
            self.caller_transport.close()

    def close(self) -> None:
        self._closed = True
        for phone in self.phones.values():
            phone.close()
        if self.caller_transport is not None:
            self.caller_transport.close()

    # -- helpers -------------------------------------------------------------
    def relative_now(self) -> float:
        if self.loop is None:
            return 0.0
        return self.loop.time() - self.t0

    @property
    def from_uri(self) -> str:
        return f"sip:drill@{self.host}"

    @property
    def contact_uri(self) -> str:
        return f"sip:drill@{self.host}:{self.caller_port}"

    @property
    def transport_label(self) -> str:
        return "TCP" if self.trunk_mode else "UDP"

    @property
    def link_down(self) -> bool:
        return self.trunk_mode and (
            self.tcp_link is None or not self.tcp_link.up
        )

    def note(self, text: str) -> None:
        self.notes.append({"at_seconds": round(self.relative_now(), 3), "text": text})

    def record(
        self,
        direction: str,
        message: SipMessage,
        extension: str | None,
        addr: tuple[str, int] | None,
        *,
        link: str | None = None,
        delivered: bool = True,
    ) -> None:
        self._seq += 1
        peer = f"{addr[0]}:{addr[1]}" if addr else None
        self.signaling.append(
            {
                "seq": self._seq,
                "at_seconds": round(self.relative_now(), 3),
                "direction": direction,
                "link": link or ("caller-tcp" if self.trunk_mode else "caller-udp"),
                "extension": extension,
                "peer": peer,
                # "sent" = drill -> next hop, "received" = next hop -> drill
                "method": message.method,
                "status": message.status_code,
                "call_id": message.get("Call-ID"),
                "cseq": message.get("CSeq"),
                "delivered": delivered,
                "start_line": message.start_line,
                "raw": message.to_bytes().decode("utf-8", errors="replace"),
            }
        )

    # -- outgoing SIP --------------------------------------------------------
    def _dispatch_outbound(self, leg: Leg, message: SipMessage) -> bool:
        """Send one message over the active caller link.

        Direct mode always delivers over UDP.  In trunk mode the message goes
        over the single TCP connection; if that connection is down it is queued
        and replayed in order after reconnect.  Returns whether it was handed
        to a live socket immediately.
        """
        addr = (self.host, leg.phone.port or 0)
        if not self.trunk_mode:
            assert self.caller_transport is not None
            self.caller_transport.sendto(message.to_bytes(), addr)
            self.record("sent", message, leg.slot.extension, addr)
            return True
        assert self.tcp_link is not None
        if self.tcp_link.try_write(message.to_bytes()):
            self.record("sent", message, leg.slot.extension,
                        (self.host, self.trunk.tcp_port or 0) if self.trunk else None)
            return True
        self._pending_outbound.append((leg, message))
        self.record(
            "sent", message, leg.slot.extension,
            (self.host, self.trunk.tcp_port or 0) if self.trunk else None,
            delivered=False,
        )
        self.note(
            f"{leg.slot.extension}: {message.method} queued while the TCP trunk "
            f"link is down ({len(self._pending_outbound)} pending)"
        )
        return False

    def _send_invite(self, leg: Leg, *, redelivery: bool = False) -> None:
        if self.loop is None:
            return
        if self.loop.time() > self.t0 + leg.slot.stop:
            leg.status = "skipped"
            self.note(f"{leg.slot.extension}: dial window elapsed before dialing")
            return
        message = build_request(
            method="INVITE",
            uri=leg.phone.uri,
            from_uri=self.from_uri,
            to_uri=leg.phone.uri,
            call_id=leg.call_id,
            cseq=leg.cseq,
            contact=self.contact_uri,
            local_host=self.host,
            local_port=self.caller_port or 0,
            branch=leg.branch,
            from_tag=leg.from_tag,
            transport=self.transport_label,
            body=_sdp(self.host, 49999, leg.cseq),
        )
        leg.invite_sent_at = self.loop.time()
        if redelivery:
            leg.invite_redelivered = True
        if leg.status in ("scheduled", "queued"):
            leg.status = "inviting"
        delivered = self._dispatch_outbound(leg, message)
        if delivered:
            leg.invite_delivered = True
        elif leg.status == "inviting":
            leg.status = "queued"
        self.note(
            f"{leg.slot.extension}: INVITE {'re-' if redelivery else ''}sent"
            f"{' (queued for reconnect)' if not delivered else ''}, plan window "
            f"{leg.slot.start}-{leg.slot.stop}s"
        )

    def _send_cancel(self, leg: Leg) -> None:
        if self.loop is None:
            return
        if leg.cancel_sent_at is not None or leg.answered:
            return
        message = build_request(
            method="CANCEL",
            uri=leg.phone.uri,
            from_uri=self.from_uri,
            to_uri=leg.phone.uri,
            call_id=leg.call_id,
            cseq=leg.cseq,
            contact=None,
            local_host=self.host,
            local_port=self.caller_port or 0,
            branch=leg.branch,
            from_tag=leg.from_tag,
            transport=self.transport_label,
        )
        leg.cancel_sent_at = self.loop.time()
        if leg.status in ("inviting", "ringing", "queued"):
            leg.status = "cancelling"
        delivered = self._dispatch_outbound(leg, message)
        if not delivered and leg.status != "cancelling":
            leg.status = "cancelling"
        self.note(
            f"{leg.slot.extension}: CANCEL sent"
            f"{' (queued for reconnect)' if not delivered else ''}"
        )

    def _send_ack_for_2xx(self, leg: Leg, response: SipMessage) -> None:
        remote_tag = response.to_tag
        leg.remote_tag = remote_tag
        leg.contact_uri = response.get("Contact") or leg.phone.uri
        message = build_request(
            method="ACK",
            uri=leg.contact_uri,
            from_uri=self.from_uri,
            to_uri=leg.phone.uri,
            call_id=leg.call_id,
            cseq=leg.cseq,
            contact=self.contact_uri,
            local_host=self.host,
            local_port=self.caller_port or 0,
            branch=new_branch(),
            from_tag=leg.from_tag,
            to_tag=remote_tag,
            transport=self.transport_label,
        )
        leg.ack_sent = True
        self._dispatch_outbound(leg, message)

    def _send_ack_for_error(self, leg: Leg, response: SipMessage) -> None:
        message = build_request(
            method="ACK",
            uri=leg.phone.uri,
            from_uri=self.from_uri,
            to_uri=leg.phone.uri,
            call_id=leg.call_id,
            cseq=leg.cseq,
            contact=None,
            local_host=self.host,
            local_port=self.caller_port or 0,
            branch=leg.branch,
            from_tag=leg.from_tag,
            to_tag=response.to_tag,
            transport=self.transport_label,
        )
        self._dispatch_outbound(leg, message)

    def _send_bye(self, leg: Leg) -> None:
        if self.loop is None:
            return
        if leg.bye_sent_at is not None:
            return
        message = build_request(
            method="BYE",
            uri=leg.contact_uri or leg.phone.uri,
            from_uri=self.from_uri,
            to_uri=leg.phone.uri,
            call_id=leg.call_id,
            cseq=leg.cseq + 1,
            contact=None,
            local_host=self.host,
            local_port=self.caller_port or 0,
            branch=new_branch(),
            from_tag=leg.from_tag,
            to_tag=leg.remote_tag,
            transport=self.transport_label,
        )
        leg.bye_sent_at = self.loop.time()
        leg.status = "bye_sent"
        self._dispatch_outbound(leg, message)
        self.note(f"{leg.slot.extension}: BYE sent")

    # -- incoming SIP --------------------------------------------------------
    def on_trunk_tcp_frame(self, data: bytes) -> None:
        """A complete SIP frame arrived from the trunk's TCP connection."""
        self._handle_inbound(data, addr=None)

    def on_caller_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        self._handle_inbound(data, addr=addr)

    def _handle_inbound(
        self, data: bytes, addr: tuple[str, int] | None
    ) -> None:
        try:
            message = SipMessage.parse(data)
        except ValueError:
            self.note(
                f"malformed SIP from {addr[0]}:{addr[1]}" if addr
                else "malformed SIP frame from trunk"
            )
            return
        call_id = message.get("Call-ID")
        leg = self.legs.get(self._extension_for_call(call_id))
        if leg is None:
            self.note(
                f"ignored SIP from {addr or 'trunk'}: unknown Call-ID"
            )
            return
        self.record("received", message, leg.slot.extension, addr)
        code = message.status_code
        if code is None:
            return  # sample phones never send requests in this drill
        cseq_method = message.cseq_method
        if code < 200:
            if leg.status in ("inviting", "ringing", "queued"):
                leg.status = "ringing"
                leg.invite_delivered = True
            return
        if code == 200 and cseq_method == "INVITE":
            self._on_200_invite(leg, message, addr)
            return
        if code == 200 and cseq_method == "CANCEL":
            return
        if code == 200 and cseq_method == "BYE":
            leg.final_code = 200
            leg.terminal = True
            leg.status = "ended"
            if self.winner is not None and self.winner is leg:
                self.status = "ended"
            self.note(f"{leg.slot.extension}: BYE accepted")
            return
        if cseq_method == "INVITE":
            # Any other final response (487 after CANCEL, 481, etc.).
            self._send_ack_for_error(leg, message)
            leg.final_code = code
            leg.terminal = True
            if leg.status != "bye_sent":
                leg.status = "ended"
            self.note(f"{leg.slot.extension}: final {code}, ACK sent")
            return
        # Other responses (e.g. 481 for CANCEL) are only traced.

    def _extension_for_call(self, call_id: str | None) -> str:
        if call_id is None:
            return ""
        for extension, leg in self.legs.items():
            if leg.call_id == call_id:
                return extension
        return ""

    def _on_200_invite(
        self, leg: Leg, response: SipMessage, addr: tuple[str, int]
    ) -> None:
        if leg.twoxx_handled:
            # Retransmitted 2xx: the transaction was already ACKed/BYEd.
            return
        leg.twoxx_handled = True
        now = self.loop.time() if self.loop else 0.0
        within_window = now <= self.t0 + leg.slot.stop
        if (
            self.winner is None
            and leg.cancel_sent_at is None
            and leg.status not in ("skipped", "ended")
            and within_window
            and not leg.answered
        ):
            leg.answered = True
            leg.answer_at = now
            leg.status = "answered"
            leg.final_code = 200
            self.winner = leg
            self.connected_extension = leg.slot.extension
            self.status = "connected"
            self._send_ack_for_2xx(leg, response)
            self.note(
                f"{leg.slot.extension}: answered inside its ring window; "
                f"call established, stopping remaining dials"
            )
            for other in self.legs.values():
                if other is leg:
                    continue
                if other.status in ("scheduled", "queued"):
                    other.status = "skipped"
                elif other.cancel_sent_at is None and other.status in (
                    "inviting",
                    "ringing",
                ):
                    self._send_cancel(other)
            self._winner.set()
            return
        # A 200 that crosses a CANCEL (or comes after another branch won):
        # it must still be ACKed and then torn down with BYE.
        self.note(
            f"{leg.slot.extension}: late 200 to INVITE after cancellation; "
            f"ACK + BYE"
        )
        leg.answered = True
        leg.answer_at = now
        leg.final_code = 200
        if leg.status != "bye_sent":
            leg.status = "late_answered"
        self._send_ack_for_2xx(leg, response)
        self._send_bye(leg)

    # -- link outage / recovery ----------------------------------------------
    def _on_trunk_recon(self, forwarded_call_ids: set[str]) -> None:
        self._trunk_forwarded = set(forwarded_call_ids)
        # The trunk's marker is authoritative: correct any optimistic flag from
        # a write that only reached a socket already being torn down.
        for leg in self.legs.values():
            if leg.call_id not in forwarded_call_ids:
                leg.invite_delivered = False
        self.note(
            "trunk reconciliation: "
            f"{len(forwarded_call_ids)} INVITE(s) confirmed forwarded over UDP"
        )

    def _on_link_restored(self) -> None:
        """Resume the original drill after the single TCP outage heals."""
        if self.loop is None:
            return
        reconnect_no = self.tcp_link.reconnect_count if self.tcp_link else 0
        self.note(
            f"TCP link restored (reconnect #{reconnect_no}); "
            "settling undelivered signaling"
        )
        # The trunk's in-band marker is the authoritative delivery record:
        # a write into a dying socket buffer does not count as forwarded.
        forwarded = set(self._trunk_forwarded)
        # 1) Replay every queued non-INVITE message in FIFO order: the CANCELs
        #    that could not be delivered during the outage are settled first.
        pending, self._pending_outbound = self._pending_outbound, []
        for leg, message in pending:
            self.note(f"{leg.slot.extension}: redelivering queued {message.method}")
            self._dispatch_outbound(leg, message)
        # 2) INVITE reconciliation: only legs whose INVITE never crossed the
        #    trunk, and whose original ring window is still open, get a fresh
        #    INVITE.  Phones that already rang answer the repeat with the last
        #    response, so an extension never rings twice.
        for leg in self.legs.values():
            if self.winner is not None:
                break
            if leg.call_id in forwarded:
                leg.invite_delivered = True
                continue
            # The trunk never saw this INVITE; any local "delivered" flag was
            # an optimistic write into a socket that was already closing.
            leg.invite_delivered = False
            if leg.status in ("scheduled", "queued", "inviting"):
                window_open = self.loop.time() <= self.t0 + leg.slot.stop
                # A CANCEL decided during the outage must be settled as a
                # CANCEL, never overtaken by a fresh INVITE.
                if window_open and leg.cancel_sent_at is None:
                    self.note(
                        f"{leg.slot.extension}: INVITE never reached the trunk; "
                        f"redelivering inside its original window"
                    )
                    self._send_invite(leg, redelivery=True)
                else:
                    leg.status = "skipped"
                    self.note(
                        f"{leg.slot.extension}: original ring window over (or "
                        f"already cancelled); undelivered INVITE is not redelivered"
                    )

    # -- scheduling ----------------------------------------------------------
    async def _sleep_until(self, when: float) -> bool:
        """Sleep until ``when``; return False if a winner cut the drill short."""
        assert self.loop is not None
        while True:
            if self.winner is not None:
                return False
            delay = when - self.loop.time()
            if delay <= 0:
                return True
            try:
                await asyncio.wait_for(self._winner.wait(), timeout=delay)
                return False
            except asyncio.TimeoutError:
                return True

    async def _dial_all(self) -> None:
        for slot in sorted(self.plan.slots, key=lambda item: (item.start, item.extension)):
            if not await self._sleep_until(self.t0 + slot.start):
                return
            await asyncio.sleep(0)
            if self.winner is not None:
                return
            leg = self.legs[slot.extension]
            if leg.status not in ("scheduled", "queued"):
                continue
            self._send_invite(leg)

    async def _stop_all(self) -> None:
        for slot in sorted(self.plan.slots, key=lambda item: (item.stop, item.extension)):
            if not await self._sleep_until(self.t0 + slot.stop):
                return
            # Let anything already queued (a 200 sent at the very end of the
            # ring window, or a buffered trunk reply) be processed first.
            await asyncio.sleep(0)
            if self.winner is not None:
                return
            leg = self.legs[slot.extension]
            if leg.status in ("inviting", "ringing", "queued") and leg.cancel_sent_at is None:
                self._send_cancel(leg)

    async def _run(self) -> None:
        assert self.loop is not None
        dial_task = asyncio.create_task(self._dial_all())
        stop_task = asyncio.create_task(self._stop_all())
        winner_task = asyncio.create_task(self._winner.wait())
        pending: set[asyncio.Task] = {dial_task, stop_task, winner_task}
        try:
            while pending:
                done, pending = await asyncio.wait(
                    pending, return_when=asyncio.FIRST_COMPLETED
                )
                if winner_task in done:
                    break
                if not pending or pending == {winner_task}:
                    break
        finally:
            for task in (dial_task, stop_task, winner_task):
                if not task.done():
                    task.cancel()
            for task in (dial_task, stop_task, winner_task):
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass

        if self.winner is not None:
            self.status = "connected"
            for leg in self.legs.values():
                if leg.status in ("scheduled", "queued"):
                    leg.status = "skipped"
        else:
            await self._finalize_no_answer()
            self.status = "no_answer"
        self.done.set()

    async def _finalize_no_answer(self) -> None:
        assert self.loop is not None
        deadline = self.loop.time() + NO_ANSWER_GRACE_SECONDS
        outage_limit = self.loop.time() + OUTAGE_WAIT_LIMIT_SECONDS
        while self.loop.time() < deadline:
            if all(
                leg.terminal or leg.status == "skipped"
                for leg in self.legs.values()
            ):
                return
            # A trunk outage can hold every final response on the relay: keep
            # waiting (bounded) until the link heals and replies are replayed.
            if self.link_down and self.loop.time() < outage_limit:
                deadline = min(outage_limit, self.loop.time() + 1.0)
            await asyncio.sleep(0.02)
        for leg in self.legs.values():
            if leg.terminal or leg.status == "skipped":
                continue
            leg.terminal = True
            if leg.status != "bye_sent":
                leg.status = "ended"
            self.note(
                f"{leg.slot.extension}: no final response before grace period ended"
            )

    # -- public actions ------------------------------------------------------
    async def hangup(self) -> bool:
        if self.winner is None or self.status not in ("connected",):
            return False
        leg = self.winner
        if leg.bye_sent_at is None:
            self._send_bye(leg)
        assert self.loop is not None
        deadline = self.loop.time() + HANGUP_GRACE_SECONDS
        while self.loop.time() < deadline and not leg.terminal:
            await asyncio.sleep(0.02)
        self.status = "ended"
        if not leg.terminal:
            leg.terminal = True
            leg.status = "ended"
        return True

    def snapshot(self) -> dict:
        return {
            "drill_id": self.drill_id,
            "status": self.status,
            "transport": "tcp-trunk" if self.trunk_mode else "direct-udp",
            "trunk": self.trunk.snapshot() if self.trunk is not None else None,
            "tcp_link": self.tcp_link.snapshot() if self.tcp_link is not None else None,
            "pending_outbound": len(self._pending_outbound),
            "created_at": self.created_at.isoformat(),
            "elapsed_seconds": round(self.relative_now(), 3),
            "caller_port": self.caller_port,
            "connected_extension": self.connected_extension,
            "total_limit_seconds": self.plan.limit,
            "max_concurrent": self.plan.capacity,
            "plan": self.plan.as_dict(),
            "extensions": [
                {
                    **self.phones[spec.extension].snapshot(),
                    "planned_start_seconds": self.legs[spec.extension].slot.start,
                    "planned_stop_seconds": self.legs[spec.extension].slot.stop,
                    "leg_state": self.legs[spec.extension].status,
                    "invite_delivered": self.legs[spec.extension].invite_delivered,
                    "invite_redelivered": self.legs[spec.extension].invite_redelivered,
                }
                for spec in self.specs
            ],
            "signaling": list(self.signaling),
            "trunk_signaling": (
                list(self.trunk.signaling) if self.trunk is not None else []
            ),
            "notes": list(self.notes),
        }
