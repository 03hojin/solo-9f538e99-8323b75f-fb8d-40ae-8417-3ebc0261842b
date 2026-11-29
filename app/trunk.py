"""SIP trunk sitting between the drill caller (TCP) and the sample phones (UDP).

Topology for a trunked drill::

    Drill caller  <---- one real TCP connection ---->  SipTrunk  <-- UDP -->  sample phones

The caller opens exactly one outbound TCP connection to the trunk.  The trunk
relays whole SIP messages: TCP frames are deframed with Content-Length framing
(so TCP segmentation / coalescing never splits or merges messages), then sent
over UDP to the phone named in the Request-URI.  Phone replies travel back over
UDP and are written onto the same TCP connection.

A drill may ask the trunk to tear the TCP connection down once:

* ``before_invite`` - cut right before the target extension's INVITE would be
  forwarded over UDP, so the INVITE never reaches the phone and has to be
  redelivered after reconnect;
* ``after_invite``  - forward the target INVITE first (the phone keeps ringing
  over UDP), then cut, holding every UDP reply until the caller reconnects.

While the connection is down the trunk also closes its listening socket, so the
caller's reconnect attempts are refused until the configured outage duration
elapses and the listener comes back.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from .sip import SipMessage

RECONNECT_INTERVAL_SECONDS = 0.2
REPLAY_DELAY_SECONDS = 0.05

# In-band control line exchanged (only) on the caller<->trunk TCP connection.
# It is never relayed to UDP; it tells the caller which INVITEs the trunk
# actually forwarded, so writes that only reached a dying socket buffer can be
# reconciled after reconnect.
RECON_MARKER_PREFIX = "X-Drill-Recon: "


def parse_sip_uri(uri: str) -> tuple[str, int]:
    """Return ``(host, port)`` for a ``sip:user@host:port`` Request-URI."""
    rest = uri.strip().lstrip("<").rstrip(">").split(":", 1)[1].split(";", 1)[0]
    hostport = rest.split("@", 1)[1] if "@" in rest else rest
    if ":" in hostport:
        host, port = hostport.rsplit(":", 1)
        return host, int(port)
    return hostport, 5060


class SipStreamDeframer:
    """Reassemble SIP messages from a byte stream (TCP 拆包 / 粘包处理).

    Feed arbitrary chunks via :meth:`feed`; receive back zero or more complete
    messages, each framed by its header-terminating ``CRLF CRLF`` plus exactly
    the number of body bytes announced by ``Content-Length``.
    """

    def __init__(self) -> None:
        self._buffer = bytearray()

    def feed(self, chunk: bytes) -> list[bytes]:
        self._buffer.extend(chunk)
        frames: list[bytes] = []
        while True:
            header_end = self._buffer.find(b"\r\n\r\n")
            if header_end < 0:
                break
            length = self._content_length(self._buffer[:header_end])
            frame_end = header_end + 4 + length
            if len(self._buffer) < frame_end:
                # Full body has not arrived yet; keep waiting.
                break
            frames.append(bytes(self._buffer[:frame_end]))
            del self._buffer[:frame_end]
        return frames

    @staticmethod
    def _content_length(header: bytes) -> int:
        for line in header.split(b"\r\n"):
            if line.lower().startswith(b"content-length:"):
                try:
                    return max(0, int(line.split(b":", 1)[1].strip()))
                except ValueError:
                    return 0
        return 0

    @property
    def buffered(self) -> int:
        return len(self._buffer)


@dataclass
class TrunkConfig:
    """How the single TCP outage of a trunked drill should look."""

    outage_extension: str
    outage_mode: str  # "before_invite" | "after_invite"
    outage_duration_seconds: float


@dataclass
class _Buffered:
    data: bytes
    addr: tuple[str, int]
    extension: str | None


class _TcpServerProtocol(asyncio.Protocol):
    def __init__(self, trunk: "SipTrunk") -> None:
        self.trunk = trunk
        self.transport: asyncio.Transport | None = None
        self.deframer = SipStreamDeframer()

    def connection_made(self, transport: asyncio.Transport) -> None:
        self.transport = transport
        self.trunk._on_tcp_connection_made(transport, self)

    def data_received(self, data: bytes) -> None:
        for frame in self.deframer.feed(data):
            self.trunk._on_tcp_frame(frame, self)

    def connection_lost(self, exc: Exception | None) -> None:
        self.trunk._on_tcp_connection_lost(self)


class _TrunkUdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, trunk: "SipTrunk") -> None:
        self.trunk = trunk

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.trunk._on_udp_datagram(data, addr)


class SipTrunk:
    """Relay between one TCP caller and the UDP sample phones."""

    def __init__(
        self,
        config: TrunkConfig | None,
        host: str = "127.0.0.1",
    ) -> None:
        self.config = config
        self.host = host
        self.loop: asyncio.AbstractEventLoop | None = None
        self.tcp_port: int | None = None
        self.udp_port: int | None = None
        self._server: asyncio.AbstractServer | None = None
        self._udp_transport: asyncio.DatagramTransport | None = None
        self._tcp_transport: asyncio.Transport | None = None
        self._tcp_protocol: _TcpServerProtocol | None = None
        self._listener_down = False
        self._cut_done = False
        self._reopen_handle: asyncio.TimerHandle | None = None
        # Call-IDs whose INVITE actually left the trunk towards a phone.
        self.forwarded_call_ids: set[str] = set()
        # addr -> extension, learned when relaying INVITEs.
        self._addr_extension: dict[tuple[str, int], str] = {}
        self._buffer: list[_Buffered] = []
        self.signaling: list[dict] = []
        self.events: list[dict] = []
        self._seq = 0
        self.t0 = 0.0
        self._closed = False

    # -- lifecycle -----------------------------------------------------------
    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.t0 = self.loop.time()
        self._server = await self.loop.create_server(
            lambda: _TcpServerProtocol(self), host=self.host, port=0
        )
        self.tcp_port = self._server.sockets[0].getsockname()[1]
        self._udp_transport, _ = await self.loop.create_datagram_endpoint(
            lambda: _TrunkUdpProtocol(self), local_addr=(self.host, 0)
        )
        self.udp_port = self._udp_transport.get_extra_info("sockname")[1]
        self._event("trunk started", {"tcp_port": self.tcp_port, "udp_port": self.udp_port})

    async def close(self) -> None:
        self._closed = True
        if self._reopen_handle is not None:
            self._reopen_handle.cancel()
            self._reopen_handle = None
        if self._tcp_transport is not None:
            self._tcp_transport.close()
        if self._udp_transport is not None:
            self._udp_transport.close()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    def relative_now(self) -> float:
        if self.loop is None:
            return 0.0
        return self.loop.time() - self.t0

    @property
    def connected(self) -> bool:
        return self._tcp_transport is not None and not self._listener_down

    @property
    def listener_down(self) -> bool:
        return self._listener_down

    # -- tracing -------------------------------------------------------------
    def _event(self, name: str, detail: dict | None = None) -> None:
        entry = {"at_seconds": round(self.relative_now(), 3), "event": name}
        if detail:
            entry.update(detail)
        self.events.append(entry)

    def _record(
        self,
        direction: str,
        link: str,
        data: bytes,
        extension: str | None,
        peer: tuple[str, int] | None,
        *,
        buffered: bool = False,
    ) -> None:
        try:
            message = SipMessage.parse(data)
            start_line = message.start_line
            method = message.method
            status = message.status_code
            call_id = message.get("Call-ID")
            cseq = message.get("CSeq")
        except ValueError:
            start_line, method, status, call_id, cseq = "<malformed>", None, None, None, None
        self._seq += 1
        self.signaling.append(
            {
                "seq": self._seq,
                "at_seconds": round(self.relative_now(), 3),
                "direction": direction,
                "link": link,
                "extension": extension,
                "peer": f"{peer[0]}:{peer[1]}" if peer else None,
                "method": method,
                "status": status,
                "call_id": call_id,
                "cseq": cseq,
                "buffered_during_outage": buffered,
                "start_line": start_line,
                "raw": data.decode("utf-8", errors="replace"),
            }
        )

    # -- TCP side (caller -> trunk -> UDP) -----------------------------------
    def _on_tcp_connection_made(
        self, transport: asyncio.Transport, protocol: _TcpServerProtocol
    ) -> None:
        self._tcp_transport = transport
        self._tcp_protocol = protocol
        self._event("TCP connection established (caller reconnected)"
                    if self._cut_done else "TCP connection established (caller)")
        # Reconciliation marker first: the authoritative set of INVITEs the
        # trunk actually forwarded over UDP.
        marker = (
            RECON_MARKER_PREFIX
            + ",".join(sorted(self.forwarded_call_ids))
            + "\r\n\r\n"
        )
        transport.write(marker.encode("ascii"))
        if self._buffer:
            # Let the caller flush its own queued messages first, then replay
            # everything the phones sent while the link was down, in order.
            assert self.loop is not None
            self.loop.call_later(REPLAY_DELAY_SECONDS, self._flush_udp_buffer)

    def _on_tcp_connection_lost(self, protocol: _TcpServerProtocol) -> None:
        if self._tcp_protocol is protocol:
            self._tcp_transport = None
            self._tcp_protocol = None
        self._event("TCP connection closed")

    def _on_tcp_frame(self, frame: bytes, protocol: _TcpServerProtocol) -> None:
        try:
            message = SipMessage.parse(frame)
        except ValueError:
            self._event("malformed TCP frame dropped")
            return
        extension = self._extension_of(message)
        self._record("received", "trunk-tcp", frame, extension,
                     protocol.transport.get_extra_info("peername") if protocol.transport else None)
        if message.method == "INVITE":
            if self._should_cut_before(message, extension):
                self._cut_tcp(
                    reason=f"outage before forwarding INVITE to {extension}",
                    forwarded=False,
                )
                return
        if self._udp_transport is None:
            return
        addr = parse_sip_uri(message.start_line.split()[1])
        if message.method == "INVITE":
            self._addr_extension[addr] = extension
            self.forwarded_call_ids.add(message.get("Call-ID") or "")
        self._udp_transport.sendto(frame, addr)
        self._record("sent", "trunk-udp", frame, extension, addr)
        if message.method == "INVITE" and self._should_cut_after(message, extension):
            self._cut_tcp(
                reason=f"outage after forwarding INVITE to {extension}",
                forwarded=True,
            )

    def _extension_of(self, message: SipMessage) -> str | None:
        try:
            uri = message.start_line.split()[1]
            return uri.split(":", 1)[1].split("@", 1)[0] or None
        except IndexError:
            return None

    def _should_cut_before(self, message: SipMessage, extension: str | None) -> bool:
        return (
            self.config is not None
            and not self._cut_done
            and self.config.outage_mode == "before_invite"
            and extension == self.config.outage_extension
        )

    def _should_cut_after(self, message: SipMessage, extension: str | None) -> bool:
        return (
            self.config is not None
            and not self._cut_done
            and self.config.outage_mode == "after_invite"
            and extension == self.config.outage_extension
        )

    def _cut_tcp(self, *, reason: str, forwarded: bool) -> None:
        self._cut_done = True
        self._event(
            "outage start",
            {
                "reason": reason,
                "duration_seconds": self.config.outage_duration_seconds
                if self.config
                else None,
                "invite_forwarded": forwarded,
            },
        )
        # Close the data connection and stop listening: reconnect attempts are
        # refused until the listener is recreated after the outage duration.
        if self._tcp_transport is not None:
            self._tcp_transport.close()
            self._tcp_transport = None
            self._tcp_protocol = None
        if self._server is not None:
            server = self._server
            self._server = None
            self._listener_down = True
            server.close()
            assert self.loop is not None
            self._reopen_handle = self.loop.call_later(
                self.config.outage_duration_seconds if self.config else 0.0,
                self._schedule_reopen,
            )
            # Drain the old listener so its port is free when we reopen.
            self.loop.create_task(self._drain_server(server))

    async def _drain_server(self, server: asyncio.AbstractServer) -> None:
        try:
            await server.wait_closed()
        except (OSError, RuntimeError):
            pass

    def _schedule_reopen(self) -> None:
        self._reopen_handle = None
        if self._closed or self.loop is None:
            return
        self.loop.create_task(self._reopen_listener())

    async def _reopen_listener(self) -> None:
        if self._closed or self.loop is None:
            return
        self._reopen_handle = None
        port = self.tcp_port
        self._server = await self.loop.create_server(
            lambda: _TcpServerProtocol(self), host=self.host, port=port
        )
        self._listener_down = False
        self._event("outage end: TCP listener reopened", {"tcp_port": port})

    # -- UDP side (phones -> trunk -> TCP) -----------------------------------
    def _on_udp_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        extension = self._addr_extension.get(addr)
        held = self._tcp_transport is None or self._listener_down
        self._record(
            "received",
            "trunk-udp",
            data,
            extension,
            addr,
            buffered=held,
        )
        if held:
            # The phones keep ringing/answering on their own; hold every reply
            # until the caller's TCP connection is back.
            self._buffer.append(_Buffered(data, addr, extension))
            self._event("UDP reply buffered during outage", {"extension": extension})
            return
        self._write_to_caller(data, extension, addr)

    def _write_to_caller(
        self,
        data: bytes,
        extension: str | None,
        addr: tuple[str, int],
        *,
        buffered: bool = False,
    ) -> None:
        if self._tcp_transport is None:
            self._buffer.append(_Buffered(data, addr, extension))
            return
        self._tcp_transport.write(data)
        self._record("sent", "trunk-tcp", data, extension, addr, buffered=buffered)

    def _flush_udp_buffer(self) -> None:
        if not self._buffer:
            return
        held, self._buffer = self._buffer, []
        self._event(f"replaying {len(held)} buffered UDP replies after reconnect")
        for item in held:
            self._write_to_caller(
                item.data, item.extension, item.addr, buffered=True
            )

    # -- snapshot ------------------------------------------------------------
    def snapshot(self) -> dict:
        return {
            "enabled": self.config is not None,
            "host": self.host,
            "tcp_port": self.tcp_port,
            "udp_port": self.udp_port,
            "state": "outage" if self._listener_down else (
                "connected" if self.connected else "waiting_for_caller"
            ),
            "config": None
            if self.config is None
            else {
                "outage_extension": self.config.outage_extension,
                "outage_mode": self.config.outage_mode,
                "outage_duration_seconds": self.config.outage_duration_seconds,
            },
            "forwarded_invite_call_ids": sorted(self.forwarded_call_ids),
            "buffered_held": len(self._buffer),
            "events": list(self.events),
            "signaling": list(self.signaling),
        }


class _CallerTcpProtocol(asyncio.Protocol):
    def __init__(self, link: "TcpCallerLink") -> None:
        self.link = link
        self.transport: asyncio.Transport | None = None
        self.deframer = SipStreamDeframer()

    def connection_made(self, transport: asyncio.Transport) -> None:
        self.transport = transport
        self.link._on_connection_made(transport, self)

    def data_received(self, data: bytes) -> None:
        for frame in self.deframer.feed(data):
            if frame.startswith(RECON_MARKER_PREFIX.encode("ascii")):
                self.link._on_recon_marker(frame)
                continue
            self.link._on_frame(frame)

    def connection_lost(self, exc: Exception | None) -> None:
        self.link._on_connection_lost(self)


class TcpCallerLink:
    """The caller side: one persistent, auto-reconnecting TCP connection."""

    def __init__(
        self,
        trunk_host: str,
        trunk_port: int,
        on_frame: "callable",
        on_restored: "callable",
        on_recon: "callable",
    ) -> None:
        self.trunk_host = trunk_host
        self.trunk_port = trunk_port
        self._on_frame_cb = on_frame
        self._on_restored_cb = on_restored
        self._on_recon_cb = on_recon
        self.loop: asyncio.AbstractEventLoop | None = None
        self.transport: asyncio.Transport | None = None
        self.protocol: _CallerTcpProtocol | None = None
        self.local_port: int | None = None
        self._supervise_task: asyncio.Task | None = None
        self._connected = asyncio.Event()
        self._was_connected = False
        self.connection_count = 0
        self.reconnect_count = 0
        self._restore_fired_for = 0
        self._closed = False

    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        self._supervise_task = self.loop.create_task(self._supervise(), name="trunk-tcp-link")
        try:
            await asyncio.wait_for(self._connected.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            # The reconnect loop keeps trying; the drill can still start.
            pass

    async def close(self) -> None:
        self._closed = True
        if self.transport is not None:
            self.transport.close()
        if self._supervise_task is not None:
            self._supervise_task.cancel()
            try:
                await self._supervise_task
            except (asyncio.CancelledError, Exception):
                pass

    @property
    def up(self) -> bool:
        return self.transport is not None and self._connected.is_set()

    # -- connection supervision ----------------------------------------------
    async def _supervise(self) -> None:
        assert self.loop is not None
        while not self._closed:
            try:
                transport, protocol = await self.loop.create_connection(
                    lambda: _CallerTcpProtocol(self),
                    host=self.trunk_host,
                    port=self.trunk_port,
                )
            except OSError:
                # Listener is down for the duration of the outage.
                await asyncio.sleep(RECONNECT_INTERVAL_SECONDS)
                continue
            self.transport = transport
            self.local_port = transport.get_extra_info("sockname")[1]
            # Wait until this socket drops.
            await self._wait_disconnected()
            if self._closed:
                break
            await asyncio.sleep(RECONNECT_INTERVAL_SECONDS)

    async def _wait_disconnected(self) -> None:
        while self.up and not self._closed:
            await asyncio.sleep(0.05)

    def _on_connection_made(
        self, transport: asyncio.Transport, protocol: _CallerTcpProtocol
    ) -> None:
        self.transport = transport
        self.protocol = protocol
        self.local_port = transport.get_extra_info("sockname")[1]
        first_connection = not self._was_connected
        self.connection_count += 1
        if not first_connection:
            self.reconnect_count += 1
        self._connected.set()
        # The reconciliation marker (sent immediately by the trunk) drives the
        # restore callback; the timer below is only a fallback.
        if not first_connection:
            assert self.loop is not None
            self.loop.call_later(0.5, self._maybe_restored)
        self._was_connected = True

    def _maybe_restored(self) -> None:
        # Fallback in case the reconciliation marker is somehow missed.
        if self.up:
            self._fire_restored()

    def _on_recon_marker(self, frame: bytes) -> None:
        payload = frame.decode("ascii", errors="replace")
        line = next(
            (ln for ln in payload.split("\r\n") if ln.startswith(RECON_MARKER_PREFIX)),
            "",
        )
        raw = line[len(RECON_MARKER_PREFIX):].strip()
        call_ids = {item for item in raw.split(",") if item}
        self._on_recon_cb(call_ids)
        self._fire_restored()

    def _fire_restored(self) -> None:
        # Exactly one restore callback per reconnection.
        if self._restore_fired_for >= self.connection_count:
            return
        self._restore_fired_for = self.connection_count
        self._restored()

    def _on_connection_lost(self, protocol: _CallerTcpProtocol) -> None:
        if self.protocol is protocol:
            self.transport = None
            self.protocol = None
        self._connected.clear()

    def _restored(self) -> None:
        try:
            self._on_restored_cb()
        except Exception:  # pragma: no cover - defensive
            pass

    # -- I/O -----------------------------------------------------------------
    def try_write(self, data: bytes) -> bool:
        """Write immediately when the connection is up; report delivery."""
        if not self.up or self.transport is None:
            return False
        try:
            self.transport.write(data)
        except (RuntimeError, ConnectionResetError):
            self._connected.clear()
            self.transport = None
            return False
        return True

    def _on_frame(self, frame: bytes) -> None:
        self._on_frame_cb(frame)

    def snapshot(self) -> dict:
        return {
            "trunk_host": self.trunk_host,
            "trunk_port": self.trunk_port,
            "local_port": self.local_port,
            "up": self.up,
            "connection_count": self.connection_count,
            "reconnect_count": self.reconnect_count,
        }
