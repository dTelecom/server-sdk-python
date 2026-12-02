"""dTelecom protocol v8 signaling and dual WebRTC peer connections."""

import asyncio
import json
import ssl
import time
from collections import deque
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from aiortc import (
    RTCBundlePolicy,
    RTCConfiguration,
    RTCIceServer,
    RTCIceTransportPolicy,
    RTCPeerConnection,
    RTCRtpSender,
    RTCSessionDescription,
)
from aiortc.sdp import candidate_from_sdp
from dtelecom_server.protocol import message_type
from google.protobuf.message import DecodeError
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from ._turn import close_peer
from .data import decode_data_packet

Request = message_type("SignalRequest")
Response = message_type("SignalResponse")


class TransportError(ConnectionError):
    """Transient failure eligible for ranked-node recovery."""


class SessionEnded(Exception):
    """A terminal session or credential error."""


def ws_origin(url: str) -> str:
    parsed = urlsplit(url)
    schemes = {"http": "ws", "https": "wss", "ws": "ws", "wss": "wss"}
    if (
        parsed.scheme not in schemes
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
    ):
        raise ValueError("Expected an issuer-provided signaling URL")
    return urlunsplit(
        (
            schemes[parsed.scheme],
            parsed.netloc.lower(),
            parsed.path.rstrip("/"),
            parsed.query,
            "",
        )
    )


def ranked_urls(primary: str, fallbacks) -> tuple[str, ...]:
    first = ws_origin(primary)
    result = [first]
    for url in fallbacks:
        try:
            normalized = ws_origin(url)
        except (TypeError, ValueError):
            continue
        if first.startswith("wss:") and normalized.startswith("ws:"):
            continue
        if normalized not in result:
            result.append(normalized)
    return tuple(result)


def signal_url(url: str, token: str, auto_subscribe: bool) -> str:
    parsed = urlsplit(url)
    path = parsed.path.rstrip("/")
    if not path.endswith("/rtc"):
        path += "/rtc"
    query = dict(parse_qsl(parsed.query))
    query.update(
        protocol=8,
        sdk="python",
        version="0.1.3",
        auto_subscribe=int(auto_subscribe),
        access_token=token,
    )
    return urlunsplit((parsed.scheme, parsed.netloc, path, urlencode(query), ""))


def configuration(join, force_tls):
    relay = force_tls or join.client_configuration.force_relay == 2
    servers = []
    for entry in join.ice_servers:
        urls = [url for url in entry.urls if not force_tls or url.startswith("turns:")]
        if urls:
            servers.append(RTCIceServer(urls, entry.username, entry.credential))
    if relay and not any(
        url.startswith(("turn:", "turns:")) for server in servers for url in server.urls
    ):
        raise TransportError("Node requires relay but returned no eligible TURN server")
    return RTCConfiguration(
        iceServers=servers,
        bundlePolicy=RTCBundlePolicy.MAX_BUNDLE,
        iceTransportPolicy=RTCIceTransportPolicy.RELAY
        if relay
        else RTCIceTransportPolicy.ALL,
    )


def stream_ids(sdp: str) -> dict[str, tuple[str, str]]:
    """Associate incoming tracks with the SFU's participantSID|trackSID msid."""
    lookup = {}
    for line in sdp.splitlines():
        if line.startswith("a=msid:"):
            fields = line[7:].split()
            if len(fields) == 2 and "|" in fields[0]:
                participant, track = fields[0].split("|", 1)
                lookup[fields[1]] = (participant, track)
        elif " msid:" in line and line.startswith("a=ssrc:"):
            fields = line.split(" msid:", 1)[1].split()
            if len(fields) == 2 and "|" in fields[0]:
                participant, track = fields[0].split("|", 1)
                lookup[fields[1]] = (participant, track)
    return lookup


class Session:
    def __init__(self, room, timeout: float):
        self.room = room
        self.timeout = timeout
        self.ws = None
        self.peers = []
        self.channels = {}
        self.reader = None
        self.pinger = None
        self.closed = False
        self._close_task = None
        self.ready = asyncio.Event()
        self.publisher_ready = asyncio.Event()
        self.subscriber_connected = asyncio.Event()
        self._early_subscriber_signals = deque()
        self._subscriber_negotiation = None
        self.ended = asyncio.Event()
        self.failure = None
        self.answer = asyncio.Event()
        self.offer_lock = asyncio.Lock()
        self.pending_ice = {0: [], 1: []}
        self.track_waiters = {}
        self.identities = {}
        self.last_pong = time.monotonic()

    async def while_alive(self, function):
        task = asyncio.ensure_future(function)
        ended = asyncio.create_task(self.ended.wait())
        try:
            async with asyncio.timeout(self.timeout):
                await asyncio.wait([task, ended], return_when=asyncio.FIRST_COMPLETED)
            if self.ended.is_set():
                raise self.failure or SessionEnded("Disconnected")
            return task.result()
        finally:
            for pending in (task, ended):
                if not pending.done():
                    pending.cancel()
            await asyncio.gather(task, ended, return_exceptions=True)

    async def open(self, url, token, auto_subscribe, force_tls):
        try:
            self.ws = await connect(
                signal_url(url, token, auto_subscribe),
                open_timeout=self.timeout,
                close_timeout=1,
                max_size=8 * 1024 * 1024,
                proxy=None,
            )
            async with asyncio.timeout(self.timeout):
                first = Response.FromString(await self.ws.recv())
        except InvalidStatus as e:
            status = e.response.status_code
            if 400 <= status < 500 and status not in (408, 429):
                raise SessionEnded(
                    f"Node refused the room grant (HTTP {status})"
                ) from None
            raise TransportError(f"Signaling unavailable (HTTP {status})") from None
        except ssl.SSLCertVerificationError:
            raise SessionEnded("Signaling certificate validation failed") from None
        except (ConnectionClosed, OSError, TimeoutError):
            raise TransportError("Could not reach signaling endpoint") from None
        if first.WhichOneof("message") != "join":
            raise SessionEnded("Node did not accept the room join")
        join = first.join
        if not join.participant.sid:
            raise SessionEnded("Node returned no participant")
        options = configuration(join, force_tls)
        self.peers = [RTCPeerConnection(options) for _ in range(2)]
        self.primary = self.peers[int(join.subscriber_primary)]
        for peer in self.peers:

            def on_state(peer=peer):
                if self.closed:
                    return
                if peer is self.peers[0] and peer.connectionState == "connected":
                    self.publisher_ready.set()
                if peer is self.peers[1] and peer.connectionState == "connected":
                    self.subscriber_connected.set()
                if peer is self.primary and peer.connectionState == "connected":
                    self.ready.set()
                if peer.connectionState == "failed":
                    self.fail(TransportError("WebRTC connection failed"))

            peer.on("connectionstatechange", on_state)
        self.pub, self.sub = self.peers
        self.sub.on("track", self._track)
        self.sub.on("datachannel", self._channel)
        self.room._joined(join)
        self.reader = asyncio.create_task(self.read())
        self.pinger = asyncio.create_task(
            self.ping(join.ping_interval or 5, join.ping_timeout or 15)
        )
        if not join.subscriber_primary:
            await self.negotiate()
        await self.while_alive(self.ready.wait())

    def _track(self, media):
        if media.kind == "audio" and media.id in self.identities:
            self.room._inbound_track(media, *self.identities[media.id])

    def _channel(self, channel):
        if channel.label not in ("_reliable", "_lossy"):
            return

        @channel.on("message")
        def on_message(raw):
            if not isinstance(raw, bytes):
                return
            try:
                packet = decode_data_packet(raw)
            except DecodeError:
                return
            self.room._data(packet)

    async def send(self, **fields):
        if self.closed or not self.ws:
            raise SessionEnded("Disconnected")
        await self.ws.send(Request(**fields).SerializeToString())

    async def receive_candidates(self, target):
        pending, self.pending_ice[target] = self.pending_ice[target], []
        for candidate in pending:
            await self.peers[target].addIceCandidate(candidate)

    async def _answer_subscriber(self, offer):
        self.identities = stream_ids(offer.sdp)
        await self.sub.setRemoteDescription(offer)
        await self.receive_candidates(1)
        await self.sub.setLocalDescription(await self.sub.createAnswer())
        desc = self.sub.localDescription
        await self.send(answer={"sdp": desc.sdp, "type": desc.type})

    async def _finish_early_negotiation(self):
        try:
            async with asyncio.timeout(self.timeout):
                await self.subscriber_connected.wait()
            while self._early_subscriber_signals:
                signal = self._early_subscriber_signals.popleft()
                if isinstance(signal, RTCSessionDescription):
                    await self._answer_subscriber(signal)
                else:
                    await self.sub.addIceCandidate(signal)
        except Exception as exc:
            self.fail(
                TransportError(f"Subscriber negotiation failed ({type(exc).__name__})")
            )
        finally:
            self._subscriber_negotiation = None

    def _candidate_for_initial_subscriber(self, candidate):
        # ICE for the first SDP still has to reach the transport to complete
        # the handshake. Candidates for new media and end-of-candidates stay
        # in wire order with the offers they follow.
        if candidate is None or self.subscriber_connected.is_set():
            return False
        mids = [
            line[6:]
            for line in self.sub.remoteDescription.sdp.splitlines()
            if line.startswith("a=mid:")
        ]
        if candidate.sdpMid is not None:
            return candidate.sdpMid in mids
        index = candidate.sdpMLineIndex
        return index is not None and 0 <= index < len(mids)

    async def handle(self, response):
        kind = response.WhichOneof("message")
        if kind == "offer":
            offer = RTCSessionDescription(response.offer.sdp, response.offer.type)
            # An SFU can add an existing microphone immediately after its data-only
            # offer. aiortc 1.17 skips starting the new receiver if the shared
            # DTLS transport is still handshaking. Let signaling deliver ICE
            # while the new offer waits for that transport.
            if self._subscriber_negotiation is not None or (
                self.sub.localDescription is not None
                and self.sub.sctp is not None
                and not self.subscriber_connected.is_set()
            ):
                self._early_subscriber_signals.append(offer)
                if self._subscriber_negotiation is None:
                    self._subscriber_negotiation = asyncio.create_task(
                        self._finish_early_negotiation()
                    )
            else:
                await self._answer_subscriber(offer)
        elif kind == "answer":
            sd = response.answer
            await self.pub.setRemoteDescription(RTCSessionDescription(sd.sdp, sd.type))
            await self.receive_candidates(0)
            self.answer.set()
        elif kind == "trickle":
            signal = response.trickle
            ice = json.loads(signal.candidateInit or "{}")
            candidate = None
            if ice.get("candidate"):
                candidate = candidate_from_sdp(
                    ice["candidate"].removeprefix("candidate:")
                )
                candidate.sdpMid = ice.get("sdpMid")
                candidate.sdpMLineIndex = ice.get("sdpMLineIndex")
            if (
                signal.target == 1
                and self._subscriber_negotiation is not None
                and not self._candidate_for_initial_subscriber(candidate)
            ):
                self._early_subscriber_signals.append(candidate)
            elif self.peers[signal.target].remoteDescription is None:
                self.pending_ice[signal.target].append(candidate)
            else:
                await self.peers[signal.target].addIceCandidate(candidate)
        elif kind == "track_published":
            event = response.track_published
            waiter = self.track_waiters.get(event.cid)
            if waiter and not waiter.done():
                waiter.set_result(event.track)
        elif kind == "leave":
            if response.leave.can_reconnect:
                self.fail(TransportError("Node requested reconnect"))
            else:
                self.fail(SessionEnded(f"Node ended session ({response.leave.reason})"))
        elif kind in ("pong", "pong_resp"):
            self.last_pong = time.monotonic()
        else:
            self.room._signal(response, kind)

    async def read(self):
        try:
            async for raw in self.ws:
                await self.handle(Response.FromString(raw))
        except ConnectionClosed as e:
            if e.rcvd and e.rcvd.code in (1008, 4001, 4003):
                self.fail(SessionEnded("Node closed session by policy"))
            else:
                self.fail(TransportError("Signaling socket closed"))
        except (ValueError, TypeError, DecodeError, OSError, RuntimeError) as e:
            self.fail(TransportError(f"Signaling receive failed ({type(e).__name__})"))
        else:
            self.fail(TransportError("Signaling socket ended"))

    async def ping(self, interval, timeout):
        try:
            while True:
                await asyncio.sleep(interval)
                if time.monotonic() - self.last_pong > interval + timeout:
                    self.fail(TransportError("Signaling heartbeat timed out"))
                    return
                await self.send(ping_req={"timestamp": int(time.time() * 1000)})
        except ConnectionClosed:
            self.fail(TransportError("Signaling socket closed"))

    def fail(self, reason):
        if not self.closed and not self.ended.is_set():
            self.failure = reason
            self.ended.set()

    def ensure_channels(self):
        # Allocate in first-offer m-line order. aiortc uses allocation order
        # to decide which BUNDLE section receives remote trickle candidates.
        if self.channels:
            return
        self.channels = {
            "reliable": self.pub.createDataChannel("_reliable", ordered=True),
            "lossy": self.pub.createDataChannel(
                "_lossy", ordered=True, maxRetransmits=1
            ),
        }

    async def negotiate(self):
        async with self.offer_lock:
            self.ensure_channels()
            self.answer.clear()
            await self.pub.setLocalDescription(await self.pub.createOffer())
            desc = self.pub.localDescription
            await self.send(offer={"sdp": desc.sdp, "type": desc.type})
            await self.while_alive(self.answer.wait())

    async def publish(self, media, name, disable_dtx, track_source=2):
        cid = media.id
        waiter = asyncio.get_running_loop().create_future()
        self.track_waiters[cid] = waiter
        try:
            await self.send(
                add_track={
                    "cid": cid,
                    "type": 0,
                    "source": track_source,
                    "name": name,
                    "disable_dtx": disable_dtx,
                }
            )
            info = await self.while_alive(waiter)
        finally:
            self.track_waiters.pop(cid, None)
        transceiver = self.pub.addTransceiver(media, direction="sendonly")
        transceiver.setCodecPreferences(
            [
                c
                for c in RTCRtpSender.getCapabilities("audio").codecs
                if c.mimeType.lower() == "audio/opus"
            ]
        )
        await self.negotiate()
        await self.while_alive(self.publisher_ready.wait())
        return info, transceiver

    async def send_data(self, packet, kind):
        self.ensure_channels()
        channel = self.channels[kind]
        if channel.readyState != "open":
            opened = asyncio.Event()
            channel.on("open", opened.set)
            try:
                if self.pub.localDescription is None:
                    await self.negotiate()
                if channel.readyState != "open":
                    await self.while_alive(opened.wait())
            finally:
                channel.remove_listener("open", opened.set)
        channel.send(packet)

    async def close(self, *, leave=False):
        # Recovery and explicit disconnect can overlap. Either caller can wait
        # for the same cleanup even if the other caller has been cancelled.
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close(leave=leave))
        await asyncio.shield(self._close_task)

    async def _close(self, *, leave):
        if leave and self.ws:
            try:
                await self.send(leave={"reason": 1})
            except ConnectionClosed:
                pass
        self.closed = True
        self.ended.set()
        tasks = [
            task
            for task in (self.reader, self.pinger, self._subscriber_negotiation)
            if task
        ]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.ws:
            await self.ws.close()
        await asyncio.gather(*(close_peer(pc) for pc in self.peers))
