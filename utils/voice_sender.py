from __future__ import annotations
import asyncio
import json
import logging
import random
import struct
import time
import uuid
import zlib
from collections import deque
from dataclasses import dataclass
from typing import Any, Callable
import aiohttp
from utils import dave_media
from utils.dave_media import DaveState, TransportCrypto
from utils.net import widen_udp_socket
from utils.user_gateway import (
    BROWSER_USER_AGENT,
    DEFAULT_GATEWAY_URL,
    GATEWAY_HEADERS,
    GATEWAY_ORIGIN,
    WS_COMPRESS,
    ZLIB_SUFFIX,
    build_identify,
    clean_token,
)

log = logging.getLogger(__name__)

VOICE_GATEWAY_VERSION = 9
OPUS_SILENCE = b"\xf8\xff\xfe"
OPUS_PAYLOAD_TYPE = 120
H264_PAYLOAD_TYPE = 101
RTX_PAYLOAD_TYPE = 102
PREFERRED_MODES = ("aead_aes256_gcm_rtpsize", "aead_xchacha20_poly1305_rtpsize")
MAX_RTP_PAYLOAD = 1100  # keep RTP + transport overhead under the MTU
AUDIO_FRAME_SAMPLES = 960  # 20 ms of Opus at 48 kHz
VIDEO_FRAME_TICKS = 3000  # 30 fps at 90 kHz
SILENCE_BYTES = 3
# Egress shaping. A whole frame's packets used to go out back-to-back; large
# motion frames and IDRs are bursts that the SFU drops pieces of. The writer
# task drains the queue through a token bucket instead.
PACING_BYTES_PER_SEC = 2_000_000  # 16 Mbit/s ceiling
# Never pace below 8 Mbit/s: Go Live sources here average ~1.5 Mbit/s, and a
# low SFU REMB estimate that slows the pacer below the source rate makes whole
# frames drop and the viewer jump. The egress path has NACK/RTX for real loss.
PACING_MIN_BYTES_PER_SEC = 1_000_000  # 8 Mbit/s floor when honouring REMB
PACING_BURST_BYTES = 32_000  # tokens accumulated for an instant burst
TX_QUEUE_MAX_PACKETS = 2048  # hard cap; the soft cap follows the pacing rate
TX_QUEUE_MAX_SECONDS = 0.5  # overload drops frames instead of growing latency
IDR_WAIT_SECONDS = 3.0  # resume forwarding if the requested IDR never comes
RTX_CACHE_PACKETS = 2048  # recent video payloads kept for NACK recovery
RATE_WINDOW_SECONDS = 5.0

class SenderError(Exception):
    pass

@dataclass
class StreamTarget:
    stream_key: str
    rtc_server_id: str
    rtc_channel_id: str
    region: str
    endpoint: str
    token: str

class _Udp(asyncio.DatagramProtocol):
    def __init__(self, on_packet=None) -> None:
        self.transport: asyncio.DatagramTransport | None = None
        self.on_packet = on_packet
        self.discovery: asyncio.Future[tuple[str, int]] = (
            asyncio.get_running_loop().create_future()
        )

    def connection_made(self, transport) -> None:
        self.transport = transport
        widen_udp_socket(transport)

    def datagram_received(self, data: bytes, addr) -> None:
        if not self.discovery.done() and len(data) >= 74 and data[:2] == b"\x00\x02":
            ip = data[8:72].split(b"\x00", 1)[0].decode()
            port = struct.unpack(">H", data[72:74])[0]
            self.discovery.set_result((ip, port))
            return
        if self.on_packet is not None:
            self.on_packet(data)

def split_annexb(data: bytes) -> list[bytes]:
    starts: list[tuple[int, int]] = []
    i = 0
    n = len(data)
    while i + 3 <= n:
        if data[i : i + 4] == b"\x00\x00\x00\x01":
            starts.append((i, 4))
            i += 4
        elif data[i : i + 3] == b"\x00\x00\x01":
            starts.append((i, 3))
            i += 3
        else:
            i += 1
    nals: list[bytes] = []
    for index, (pos, size) in enumerate(starts):
        start = pos + size
        end = starts[index + 1][0] if index + 1 < len(starts) else n
        if end > start:
            nals.append(data[start:end])
    return nals

def packetize_h264(nals: list[bytes], max_payload: int = MAX_RTP_PAYLOAD) -> list[tuple[bytes, bool]]:
    packets: list[tuple[bytes, bool]] = []
    for index, nal in enumerate(nals):
        last_nal = index == len(nals) - 1
        if len(nal) <= max_payload:
            packets.append((nal, last_nal))
            continue
        header = nal[0]
        body = nal[1:]
        chunk = max(1, max_payload - 2)
        pos = 0
        while pos < len(body):
            first = pos == 0
            last = pos + chunk >= len(body)
            fu_indicator = (header & 0xE0) | 28
            fu_header = (0x80 if first else 0) | (0x40 if last else 0) | (header & 0x1F)
            packets.append(
                (bytes([fu_indicator, fu_header]) + body[pos : pos + chunk], last_nal and last)
            )
            pos += chunk
    return packets

class Sender:
    def __init__(
        self,
        token: str,
        *,
        guild_id: int,
        channel_id: int,
        gateway_url: str = DEFAULT_GATEWAY_URL,
        on_end: Callable[[str], None] | None = None,
        on_stream_join: Callable[[list[int]], None] | None = None,
        on_stream_leave: Callable[[int], None] | None = None,
        on_call_join: Callable[[list[int]], None] | None = None,
        on_call_leave: Callable[[int], None] | None = None,
    ) -> None:
        self._token = clean_token(token)
        self._guild_id = int(guild_id)
        self._channel_id = int(channel_id)  # channel B
        self._gateway_url = gateway_url
        self._launch_id = str(uuid.uuid4())
        # Set by the relay: called once if the media path dies on its own.
        self.on_end = on_end
        self._end_signalled = False
        # Set by the relay: viewer presence from the two voice sockets. The
        # stream socket sees Go Live viewers; the channel socket sees the
        # voice call in B. These are storage-only, never user-facing.
        self.on_stream_join = on_stream_join
        self.on_stream_leave = on_stream_leave
        self.on_call_join = on_call_join
        self.on_call_leave = on_call_leave

        self._http: aiohttp.ClientSession | None = None
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._inflater = zlib.decompressobj()
        self._buf = bytearray()
        self._seq: int | None = None
        self._tasks: list[asyncio.Task] = []
        self._closing = False
        self._futures: dict[str, asyncio.Future] = {}

        self.user_id = ""
        self.session_id = ""
        self.voice_session_id = ""
        self.stream_key = ""
        self.target: StreamTarget | None = None

        self._voice_ws: aiohttp.ClientWebSocketResponse | None = None
        self._voice_seq = -1
        self._voice_tasks: list[asyncio.Task] = []
        self._udp: _Udp | None = None
        self._crypto: TransportCrypto | None = None
        self._dave: DaveState | None = None
        self.encryptor: Any | None = None

        # Channel voice connection: the relayed call audio, transmitted as the
        # sender account's microphone. Separate socket, group and keys from the
        # Go Live stream above.
        self._channel_ws: aiohttp.ClientWebSocketResponse | None = None
        self._channel_seq = -1
        self._channel_tasks: list[asyncio.Task] = []
        self._channel_udp: _Udp | None = None
        self._channel_crypto: TransportCrypto | None = None
        self._channel_dave: DaveState | None = None
        self.channel_encryptor: Any | None = None
        self._voice_server_token = ""
        self.mic_ssrc = 0
        self._mic_seq = random.getrandbits(16)
        self._mic_counter = random.getrandbits(32)
        self._mic_speaking = False
        self._last_mic_at = 0.0
        self.mic_sent = 0
        self.mic_dropped = 0
        self.voice_state = "not connected"

        self.audio_ssrc = 0
        self.video_ssrc = random.getrandbits(32)
        self.rtx_ssrc = random.getrandbits(32)
        self._counter = random.getrandbits(32)
        self._audio_seq = random.getrandbits(16)
        self._audio_ts = random.getrandbits(32)
        self._video_seq = random.getrandbits(16)
        self._video_ts = random.getrandbits(32)

        self.audio_sent = 0
        self.video_sent = 0
        self.keyframes_sent = 0
        self.packets_sent = 0
        self.bytes_sent = 0
        self.dropped = 0
        self.rtcp_received = 0
        self.rtcp_failures = 0
        self.pli_requests = 0
        self._udp_logged = 0
        self._rtcp_failure_logged = 0
        # Egress path: paced queue, RTX recovery and the SFU's own feedback.
        self._tx_queue: deque[bytes] = deque()
        self._tx_audio: deque[bytes] = deque()
        self._tx_event = asyncio.Event()
        self._rate_window: deque[tuple[float, int]] = deque()
        self._rtx_seq = random.getrandbits(16)
        self._video_rtx_cache: dict[int, tuple[int, bool, bytes]] = {}
        self.queue_dropped = 0
        self.nacks_received = 0
        self.retransmits = 0
        self.retransmit_misses = 0
        self.rr_fraction_lost = 0
        self.rr_cumulative_lost = 0
        self.remb_bps = 0
        self._awaiting_idr = False
        self._awaiting_idr_since = 0.0
        self._sink_wants_logged = False
        self._rtcp_seen: set[tuple[int, int]] = set()
        # Set by the relay: ask A for a fresh IDR when the viewer needs one.
        self.on_keyframe_request: Callable[[], Any] | None = None
        self._last_pli_at = 0.0
        # Each kind keeps an offset and the last source timestamp so outgoing
        # RTP follows A's real pacing instead of a fixed frame rate.
        self._audio_ts_offset: int | None = None
        self._video_ts_offset: int | None = None
        self._audio_src_ts: int | None = None
        self._video_src_ts: int | None = None
        self.state = "starting"

    async def start(self) -> None:
        self._futures = {
            name: asyncio.get_running_loop().create_future()
            for name in (
                "ready", "voice", "voice_server", "stream_create",
                "stream_server", "voice_ready", "session_description",
                "channel_voice_ready", "channel_voice_session",
            )
        }
        await self._connect_gateway()
        await self._join_voice()
        await self._connect_channel_voice()
        await self._create_stream()
        await self._connect_stream_voice()
        self.state = "waiting for viewer"
        log.info(
            "sender: live in channel %s as %s (stream %s)",
            self._channel_id, self.user_id, self.stream_key,
        )

    @property
    def can_send(self) -> bool:
        return (
            self.encryptor is not None
            and self._udp is not None
            and self._crypto is not None
            and self.encryptor.has_key_ratchet()
        )

    def send_audio(self, opus: bytes, source_ts: int | None = None) -> bool:
        encryptor = self.encryptor
        if encryptor is None or not self.can_send or not opus:
            self.dropped += 1
            return False
        if opus == OPUS_SILENCE:
            frame = opus  # protocol silence packets pass through unencrypted
        else:
            frame = encryptor.encrypt(
                dave_media.dave.MediaType.audio, self.audio_ssrc, opus
            )
            if frame is None:
                self.dropped += 1
                return False
        self._audio_ts = self._map_timestamp("audio", source_ts, AUDIO_FRAME_SAMPLES)
        self._send_rtp(
            self.audio_ssrc, OPUS_PAYLOAD_TYPE, self._audio_seq, self._audio_ts,
            frame, marker=False, audio=True,
        )
        self._audio_seq = (self._audio_seq + 1) & 0xFFFF
        self.audio_sent += 1
        self.state = "relaying"
        return True

    def send_video(self, annexb: bytes, source_ts: int | None = None) -> bool:
        encryptor = self.encryptor
        if encryptor is None or not self.can_send or len(annexb) < 5:
            self.dropped += 1
            return False
        # The plaintext NAL headers are authoritative for keyframe detection;
        # the protocol frame's headers should be visible too, but there is no
        # reason to parse them for this.
        plain_nals = split_annexb(annexb)
        keyframe = any((nal[0] & 0x1F) == 5 for nal in plain_nals)
        if self._awaiting_idr and not keyframe:
            if time.monotonic() - self._awaiting_idr_since < IDR_WAIT_SECONDS:
                # An earlier overrun dropped a frame this one references;
                # sending it would only repaint garbage, so wait for the IDR
                # we asked for.
                self.queue_dropped += 1
                return False
            # The request did not produce one: resume rather than freeze.
            self._awaiting_idr = False
        frame = encryptor.encrypt(
            dave_media.dave.MediaType.video, self.video_ssrc, annexb
        )
        if frame is None:
            self.dropped += 1
            return False
        nals = split_annexb(frame)
        if not nals:
            self.dropped += 1
            return False
        packets = packetize_h264(nals)
        # A keyframe resets the reference chain, so let it in even when the
        # soft latency budget is exceeded; only the hard cap stops it.
        limit = TX_QUEUE_MAX_PACKETS if keyframe else self._tx_queue_limit()
        if len(self._tx_queue) + len(packets) > limit:
            # The pacer is behind (the path is slower than the source).
            # Dropping the whole frame keeps the stream decodable, unlike
            # losing random packets mid-frame.
            self.queue_dropped += 1
            if self.queue_dropped <= 5 or self.queue_dropped % 100 == 0:
                log.info(
                    "sender: queue overrun, dropping frame (total %d, q %d, "
                    "limit %d, rate %.0f kbps, awaiting_idr %s)",
                    self.queue_dropped,
                    len(self._tx_queue),
                    limit,
                    self._pacing_rate() * 8 / 1000,
                    self._awaiting_idr,
                )
            self._awaiting_idr = True
            self._awaiting_idr_since = time.monotonic()
            self._ask_for_keyframe()
            return False
        if keyframe:
            self._awaiting_idr = False
        self._video_ts = self._map_timestamp("video", source_ts, VIDEO_FRAME_TICKS)
        for payload, marker in packets:
            self._send_rtp(
                self.video_ssrc, H264_PAYLOAD_TYPE, self._video_seq, self._video_ts,
                payload, marker=marker,
            )
            self._video_seq = (self._video_seq + 1) & 0xFFFF
        self.video_sent += 1
        if keyframe:
            self.keyframes_sent += 1
            if self.keyframes_sent == 1:
                log.info("sender: first keyframe forwarded (%d B)", len(annexb))
            else:
                log.info(
                    "sender: keyframe forwarded (%d B, #%d)",
                    len(annexb), self.keyframes_sent,
                )
        self.state = "relaying"
        return True

    def status(self) -> str:
        return (
            f"{self.state}; audio {self.audio_sent}, video {self.video_sent} "
            f"(keys {self.keyframes_sent}), dropped {self.dropped + self.queue_dropped}, "
            f"tx {self.bytes_sent // 1024} KiB "
            f"({self._current_rate() / 1000:.0f} kbps, "
            f"q {len(self._tx_queue) + len(self._tx_audio)}), "
            f"loss {self.rr_fraction_lost * 100 // 255}%/"
            f"{self.rr_cumulative_lost}, nack {self.nacks_received}, "
            f"rtx {self.retransmits} (miss {self.retransmit_misses}), "
            f"remb {self.remb_bps // 1000}k, rtcp {self.rtcp_received} "
            f"(fail {self.rtcp_failures}), pli {self.pli_requests}; "
            f"voice {self.voice_state}, "
            f"mic {self.mic_sent} (dropped {self.mic_dropped})"
        )

    def stats(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "viewer_ready": self.can_send,
            "audio_sent": self.audio_sent,
            "video_sent": self.video_sent,
            "keyframes_sent": self.keyframes_sent,
            "dropped": self.dropped + self.queue_dropped,
            "bytes_sent": self.bytes_sent,
            "packets_sent": self.packets_sent,
            "tx_kbps": round(self._current_rate() / 1000),
            "queue": len(self._tx_queue) + len(self._tx_audio),
            "nacks": self.nacks_received,
            "retransmits": self.retransmits,
            "retransmit_misses": self.retransmit_misses,
            "rr_fraction_lost": self.rr_fraction_lost,
            "rr_cumulative_lost": self.rr_cumulative_lost,
            "remb_bps": self.remb_bps,
            "rtcp_failures": self.rtcp_failures,
            "pli": self.pli_requests,
            "voice_state": self.voice_state,
            "mic_ready": self.can_send_voice,
            "mic_sent": self.mic_sent,
            "mic_dropped": self.mic_dropped,
        }

    async def close(self) -> None:
        self._closing = True
        self.on_end = None
        await self._leave_stream()
        current = asyncio.current_task()
        for task in self._tasks + self._voice_tasks + self._channel_tasks:
            if task is not current:
                task.cancel()
        if self._channel_ws is not None and not self._channel_ws.closed:
            await self._channel_ws.close()
        if self._channel_udp is not None and self._channel_udp.transport is not None:
            self._channel_udp.transport.close()
        if self._voice_ws is not None and not self._voice_ws.closed:
            await self._voice_ws.close()
        if self._udp is not None and self._udp.transport is not None:
            self._udp.transport.close()
        if self._ws is not None and not self._ws.closed:
            await self._ws.close()
        if self._http is not None:
            await self._http.close()

    async def _leave_stream(self) -> None:
        ws = self._ws
        if ws is None or ws.closed:
            return
        try:
            if self.stream_key:
                await asyncio.wait_for(
                    self._send(19, {"stream_key": self.stream_key}), 2.0
                )
            await asyncio.wait_for(
                self._send(4, {
                    "guild_id": str(self._guild_id),
                    "channel_id": None,
                    "self_mute": False,
                    "self_deaf": False,
                }),
                2.0,
            )
            log.info("sender: ended its Go Live and left the channel")
        except Exception:
            log.info("sender: explicit stream/voice leave failed; closing anyway")

    def _signal_end(self, reason: str) -> None:
        if self._closing or self._end_signalled or self.on_end is None:
            return
        self._end_signalled = True
        self.on_end(reason)

    async def _token_status(self) -> int | str:
        assert self._http is not None
        try:
            async with self._http.get(
                "https://discord.com/api/v9/users/@me",
                headers={"Authorization": self._token},
            ) as response:
                return response.status
        except aiohttp.ClientError as e:
            return type(e).__name__

    async def _connect_gateway(self) -> None:
        self._http = aiohttp.ClientSession(headers={"User-Agent": BROWSER_USER_AGENT})
        status = await self._token_status()
        if status == 401:
            raise SenderError("Sender token is invalid (API returned 401).")
        if status == 403:
            raise SenderError("Sender account is locked or needs verification (403).")
        if status != 200:
            raise SenderError(f"Unexpected API status {status} checking the sender token.")
        try:
            self._ws = await self._http.ws_connect(
                self._gateway_url,
                max_msg_size=0,
                origin=GATEWAY_ORIGIN,
                headers=GATEWAY_HEADERS,
                compress=WS_COMPRESS,
            )
        except aiohttp.ClientError as e:
            raise SenderError(f"Couldn't reach the gateway: {e}") from e
        self._tasks.append(asyncio.create_task(self._read_loop()))
        await self._wait("ready", 20, "the sender to log in")

    async def _join_voice(self) -> None:
        await self._send(4, {
            "guild_id": str(self._guild_id),
            "channel_id": str(self._channel_id),
            "self_mute": False,
            "self_deaf": False,
            "self_video": False,
            "flags": 2,
        })
        await self._wait("voice", 20, "the sender to join the voice channel")

    async def _create_stream(self) -> None:
        self.stream_key = f"guild:{self._guild_id}:{self._channel_id}:{self.user_id}"
        await self._send(18, {
            "type": "guild",
            "guild_id": str(self._guild_id),
            "channel_id": str(self._channel_id),
            "preferred_region": None,
        })
        created = await self._wait("stream_create", 20, "the stream to be created")
        server = await self._wait("stream_server", 20, "the stream server")
        await self._send(22, {"stream_key": self.stream_key, "paused": False})
        self.target = StreamTarget(
            stream_key=self.stream_key,
            rtc_server_id=str(created["rtc_server_id"]),
            rtc_channel_id=str(created["rtc_channel_id"]),
            region=created.get("region", "?"),
            endpoint=server["endpoint"],
            token=server["token"],
        )
        log.info("sender: stream region %s", self.target.region)

    def _note(self, event: str) -> None:
        log.info("sender gateway: %s", event)

    def _notify_joins(self, callback: Callable[[list[int]], None] | None, user_ids) -> None:
        if callback is None:
            return
        own = int(self.user_id) if self.user_id else None
        found: list[int] = []
        for raw in user_ids or ():
            try:
                uid = int(raw)
            except (TypeError, ValueError):
                continue
            if uid > 0 and uid != own:
                found.append(uid)
        if found:
            callback(found)

    def _notify_leave(self, callback: Callable[[int], None] | None, raw) -> None:
        if callback is None:
            return
        try:
            uid = int(raw)
        except (TypeError, ValueError):
            return
        own = int(self.user_id) if self.user_id else None
        if uid > 0 and uid != own:
            callback(uid)

    async def _send(self, op: int, d: Any) -> None:
        assert self._ws is not None
        await self._ws.send_str(json.dumps({"op": op, "d": d}))

    async def _wait(self, name: str, timeout: float, what: str) -> Any:
        try:
            return await asyncio.wait_for(asyncio.shield(self._futures[name]), timeout)
        except asyncio.TimeoutError:
            raise SenderError(f"Timed out waiting for {what}.") from None

    def _resolve(self, name: str, value: Any) -> None:
        future = self._futures.get(name)
        if future is not None and not future.done():
            future.set_result(value)

    async def _read_loop(self) -> None:
        assert self._ws is not None
        try:
            async for message in self._ws:
                if message.type == aiohttp.WSMsgType.BINARY:
                    self._buf.extend(message.data)
                    if message.data[-4:] != ZLIB_SUFFIX:
                        continue
                    payload = json.loads(self._inflater.decompress(bytes(self._buf)))
                    self._buf.clear()
                elif message.type == aiohttp.WSMsgType.TEXT:
                    payload = json.loads(message.data)
                else:
                    continue
                await self._handle(payload)
        except Exception as e:
            log.warning("sender gateway loop error: %s", type(e).__name__)
        finally:
            if not self._closing:
                log.warning("sender gateway closed (code %s)", self._ws.close_code)
                if self._voice_ws is None or self._voice_ws.closed:
                    # No media socket either: there is nothing left to send on.
                    self._signal_end("gateway closed before the stream socket")
                else:
                    # Like the watcher: the main gateway is not the media path.
                    log.info("sender: stream socket still open; continuing")

    async def _handle(self, payload: dict) -> None:
        op = payload.get("op")
        if payload.get("s") is not None:
            self._seq = payload["s"]
        if op == 10:
            self._tasks.append(asyncio.create_task(self._heartbeat(payload["d"]["heartbeat_interval"])))
            await self._send(2, build_identify(self._token, self._launch_id))
        elif op == 1:
            await self._send(1, self._seq)
        elif op == 0:
            self._dispatch(payload["t"], payload.get("d") or {})

    def _dispatch(self, event: str, d: dict) -> None:
        if event == "READY":
            self.user_id = d["user"]["id"]
            self.session_id = d.get("session_id", "")
            self._resolve("ready", True)
        elif event == "VOICE_STATE_UPDATE":
            if d.get("user_id") != self.user_id:
                return
            if str(d.get("channel_id")) == str(self._channel_id):
                self.voice_session_id = d.get("session_id") or self.session_id
                self._resolve("voice", True)
        elif event == "VOICE_SERVER_UPDATE":
            # The guild voice server for channel B (the stream server comes
            # separately as STREAM_SERVER_UPDATE).
            if str(d.get("guild_id")) == str(self._guild_id):
                self._resolve("voice_server", d)
        elif event == "STREAM_CREATE" and d.get("stream_key") == self.stream_key:
            self._resolve("stream_create", d)
        elif event == "STREAM_SERVER_UPDATE" and d.get("stream_key") == self.stream_key:
            self._resolve("stream_server", d)

    async def _heartbeat(self, interval_ms: int) -> None:
        interval = interval_ms / 1000
        await asyncio.sleep(interval * random.random())
        while True:
            await self._send(1, self._seq)
            await asyncio.sleep(interval)

    async def _connect_stream_voice(self) -> None:
        assert self.target is not None and self._http is not None
        target = self.target
        if dave_media.available():
            self.encryptor = dave_media.dave.Encryptor()
            self._dave = DaveState(
                group_id=int(target.rtc_server_id) - 1,
                self_user_id=self.user_id,
                streamer_user_id=self.user_id,  # we are the sender of this group
                self_encryptor=self.encryptor,
            )
        host = target.endpoint.removeprefix("wss://").rstrip("/")
        url = f"wss://{host}/?v={VOICE_GATEWAY_VERSION}"
        try:
            self._voice_ws = await self._http.ws_connect(url, max_msg_size=0)
        except aiohttp.ClientError as e:
            raise SenderError(f"Couldn't reach the sender's stream server: {e}") from e
        self._voice_tasks.append(asyncio.create_task(self._voice_loop()))
        ready = await self._wait("voice_ready", 15, "the sender's stream voice server")

        mode = next((m for m in PREFERRED_MODES if m in ready.get("modes", [])), None)
        if mode is None:
            raise SenderError(f"No supported transport mode in {ready.get('modes')}")
        ip, port = await self._discover(ready["ip"], ready["port"], ready["ssrc"])
        # Paced egress: frames and RTX retransmissions both go through this.
        writer = asyncio.create_task(self._stream_writer())
        writer.add_done_callback(self._on_writer_done)
        self._voice_tasks.append(writer)
        self._voice_tasks.append(asyncio.create_task(self._status_loop()))

        self.audio_ssrc = int(ready["ssrc"])
        if self.encryptor is not None:
            self.encryptor.assign_ssrc_to_codec(self.audio_ssrc, dave_media.dave.Codec.opus)
            self.encryptor.assign_ssrc_to_codec(self.video_ssrc, dave_media.dave.Codec.h264)

        await self._voice_send(1, {
            "protocol": "udp",
            "data": {"address": ip, "port": port, "mode": mode},
            "codecs": [
                {"name": "opus", "type": "audio", "priority": 1000, "payload_type": OPUS_PAYLOAD_TYPE},
                {"name": "H264", "type": "video", "priority": 1000, "payload_type": H264_PAYLOAD_TYPE,
                 "rtx_payload_type": RTX_PAYLOAD_TYPE, "encode": True, "decode": False},
            ],
        })
        session = await self._wait("session_description", 15, "the sender's session description")
        if self._crypto is None:
            raise SenderError("Session description arrived without a usable secret_key.")
        log.info(
            "sender voice: mode %s codec %s dave v%s",
            session.get("mode"), session.get("video_codec"), session.get("dave_protocol_version"),
        )
        await self._voice_send(12, {
            "audio_ssrc": self.audio_ssrc,
            "video_ssrc": self.video_ssrc,
            "rtx_ssrc": self.rtx_ssrc,
            "streams": [{
                "type": "video", "rid": "100", "ssrc": self.video_ssrc,
                "active": True, "quality": 100, "rtx_ssrc": self.rtx_ssrc,
                "max_bitrate": 8_000_000, "max_framerate": 60,
                "max_resolution": {"type": "source", "width": 0, "height": 0},
            }],
        })
        # Reference streamers signal speaking on the stream socket before media.
        await self._voice_send(5, {
            "speaking": 2,
            "ssrc": self.audio_ssrc,
            "delay": 0,
        })

    # --- channel voice connection (the relayed call audio as our microphone) ---

    async def _connect_channel_voice(self) -> None:
        server = await self._wait("voice_server", 20, "the voice server")
        endpoint = str(server.get("endpoint") or "")
        token = str(server.get("token") or "")
        if not endpoint or not token:
            raise SenderError("The voice server update had no endpoint or token.")
        self._voice_server_token = token
        if dave_media.available():
            self.channel_encryptor = dave_media.dave.Encryptor()
            self._channel_dave = DaveState(
                group_id=self._channel_id,
                self_user_id=self.user_id,
                # The sender is normally the first member in B: it creates the
                # voice group, then commits adds for people who join later.
                streamer_user_id=self.user_id,
                self_encryptor=self.channel_encryptor,
            )
        host = endpoint.removeprefix("wss://").rstrip("/")
        try:
            self._channel_ws = await self._http.ws_connect(
                f"wss://{host}/?v={VOICE_GATEWAY_VERSION}", max_msg_size=0
            )
        except aiohttp.ClientError as e:
            raise SenderError(f"Couldn't reach the voice server: {e}") from e
        self._channel_tasks.append(asyncio.create_task(self._channel_loop()))
        self.voice_state = "connecting"

        ready = await self._wait("channel_voice_ready", 15, "the voice server handshake")
        mode = next((m for m in PREFERRED_MODES if m in ready.get("modes", [])), None)
        if mode is None:
            raise SenderError(f"No supported transport mode in {ready.get('modes')}")
        ip, port = await self._channel_discover(ready["ip"], ready["port"], ready["ssrc"])
        self.mic_ssrc = int(ready.get("ssrc") or 0)
        if not self.mic_ssrc:
            raise SenderError("The voice server didn't assign a microphone SSRC.")
        if self.channel_encryptor is not None:
            self.channel_encryptor.assign_ssrc_to_codec(
                self.mic_ssrc, dave_media.dave.Codec.opus
            )
        await self._channel_send(1, {
            "protocol": "udp",
            "data": {"address": ip, "port": port, "mode": mode},
            "codecs": [{
                "name": "opus", "type": "audio", "priority": 1000,
                "payload_type": OPUS_PAYLOAD_TYPE, "encode": True, "decode": False,
            }],
        })
        session = await self._wait("channel_voice_session", 15, "the voice session description")
        if self._channel_crypto is None:
            raise SenderError("The voice session description had no secret_key.")
        log.info(
            "sender voice: channel %s, mode %s, dave v%s, mic ssrc %s",
            self._channel_id, session.get("mode"),
            session.get("dave_protocol_version"), self.mic_ssrc,
        )
        # The gateway expects Speaking before media; sending it now (rather
        # than racing the first UDP packet) also registers the ssrc. The idle
        # watcher turns it off again until there is audio to relay.
        await self._channel_send(5, {
            "speaking": 1, "delay": 0, "ssrc": self.mic_ssrc,
        })
        self._mic_speaking = True
        self._last_mic_at = time.monotonic()
        self._channel_tasks.append(asyncio.create_task(self._mic_idle_watch()))

    async def _channel_discover(self, ip: str, port: int, ssrc: int) -> tuple[str, int]:
        loop = asyncio.get_running_loop()
        udp = self._channel_udp = _Udp(None)
        await loop.create_datagram_endpoint(lambda: udp, remote_addr=(ip, port))
        transport = udp.transport
        assert transport is not None
        packet = struct.pack(">HHI", 1, 70, ssrc) + b"\x00" * 66
        for _ in range(3):
            transport.sendto(packet)
            try:
                return await asyncio.wait_for(asyncio.shield(udp.discovery), 2)
            except asyncio.TimeoutError:
                continue
        raise SenderError("No reply to UDP IP discovery from the voice server.")

    @property
    def can_send_voice(self) -> bool:
        return (
            self.channel_encryptor is not None
            and self._channel_udp is not None
            and self._channel_crypto is not None
            and self.channel_encryptor.has_key_ratchet()
        )

    def send_voice_audio(self, opus: bytes, rtp_ts: int) -> bool:
        encryptor = self.channel_encryptor
        if encryptor is None or not self.can_send_voice or not opus:
            self.mic_dropped += 1
            return False
        if opus == OPUS_SILENCE:
            frame = opus  # protocol silence packets pass through unencrypted
        else:
            frame = encryptor.encrypt(
                dave_media.dave.MediaType.audio, self.mic_ssrc, opus
            )
            if frame is None:
                self.mic_dropped += 1
                return False
        self._ensure_speaking()
        self._send_mic_rtp(rtp_ts, frame)
        self._mic_seq = (self._mic_seq + 1) & 0xFFFF
        self.mic_sent += 1
        self._last_mic_at = time.monotonic()
        self.voice_state = "relaying"
        return True

    def _send_mic_rtp(self, timestamp: int, payload: bytes) -> None:
        udp = self._channel_udp
        crypto = self._channel_crypto
        if udp is None or udp.transport is None or crypto is None:
            return
        header = struct.pack(
            ">BBHII", 0x80, OPUS_PAYLOAD_TYPE, self._mic_seq,
            timestamp & 0xFFFFFFFF, self.mic_ssrc,
        )
        self._mic_counter = (self._mic_counter + 1) & 0xFFFFFFFF
        udp.transport.sendto(crypto.encrypt_packet(header, payload, self._mic_counter))

    def _ensure_speaking(self) -> None:
        # The gateway expects a Speaking packet before media on this ssrc.
        if self._mic_speaking:
            return
        self._mic_speaking = True
        self._spawn_channel(self._channel_send(5, {
            "speaking": 1, "delay": 0, "ssrc": self.mic_ssrc,
        }))

    def _spawn_channel(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._channel_tasks.append(task)
        task.add_done_callback(
            lambda t: self._channel_tasks.remove(t) if t in self._channel_tasks else None
        )

    async def _mic_idle_watch(self) -> None:
        while not self._closing:
            await asyncio.sleep(0.5)
            if not self._mic_speaking:
                continue
            if time.monotonic() - self._last_mic_at < 1.0:
                continue
            self._mic_speaking = False
            try:
                await self._channel_send(5, {
                    "speaking": 0, "delay": 0, "ssrc": self.mic_ssrc,
                })
            except Exception:
                return

    async def _channel_send(self, op: int, d: Any) -> None:
        ws = self._channel_ws
        if ws is None or ws.closed:
            return
        await ws.send_str(json.dumps({"op": op, "d": d}))

    async def _channel_actions(self, actions) -> None:
        for action in actions:
            if action.data is not None:
                await self._channel_send(action.op, action.data)
            elif action.binary is not None and self._channel_ws is not None:
                await self._channel_ws.send_bytes(bytes([action.op]) + action.binary)

    async def _channel_loop(self) -> None:
        assert self._channel_ws is not None
        try:
            async for message in self._channel_ws:
                if message.type == aiohttp.WSMsgType.TEXT:
                    await self._channel_handle_json(json.loads(message.data))
                elif message.type == aiohttp.WSMsgType.BINARY and len(message.data) >= 3:
                    self._channel_seq = struct.unpack(">H", message.data[:2])[0]
                    await self._channel_handle_binary(message.data[2], message.data[3:])
        except Exception as e:
            log.warning("sender voice loop error: %s", type(e).__name__)
        finally:
            if not self._closing:
                code = self._channel_ws.close_code
                log.warning("sender voice channel closed (code %s); call audio stops", code)
                self.voice_state = f"closed (code {code})"

    async def _channel_handle_json(self, payload: dict) -> None:
        op = payload.get("op")
        d = payload.get("d") or {}
        if payload.get("seq") is not None:
            self._channel_seq = payload["seq"]
        if op == 8:
            self._channel_tasks.append(
                asyncio.create_task(self._channel_heartbeat(d["heartbeat_interval"]))
            )
            await self._channel_send(0, {
                "server_id": str(self._guild_id),
                "user_id": self.user_id,
                "session_id": self.voice_session_id,
                "token": self._voice_server_token,
                "video": False,
                "streams": [],
                "max_dave_protocol_version": 1,
            })
        elif op == 2:
            self._resolve("channel_voice_ready", d)
        elif op == 4:
            await self._on_channel_session_description(d)
            self._resolve("channel_voice_session", d)
        elif op == 11:
            if self._channel_dave is not None:
                self._channel_dave.add_recognized_users(d.get("user_ids") or [])
            self._notify_joins(self.on_call_join, d.get("user_ids"))
        elif op == 13:
            if self._channel_dave is not None and d.get("user_id"):
                self._channel_dave.remove_recognized_user(d["user_id"])
            self._notify_leave(self.on_call_leave, d.get("user_id"))
        elif op == 21 and self._channel_dave is not None:
            await self._channel_actions(self._channel_dave.prepare_transition(
                int(d.get("transition_id", 0)), int(d.get("protocol_version", 0))
            ))
        elif op == 22 and self._channel_dave is not None:
            self._channel_dave.execute_transition(int(d.get("transition_id", 0)))
            if self.can_send_voice:
                self.voice_state = "relaying"
                log.info("sender voice: mic ratchet ready; call audio can flow")
        elif op == 24 and self._channel_dave is not None:
            await self._channel_actions(self._channel_dave.on_prepare_epoch(
                int(d.get("epoch", 0)), int(d.get("protocol_version", 0))
            ))

    async def _on_channel_session_description(self, d: dict) -> None:
        mode = d.get("mode")
        secret_key = d.get("secret_key")
        if mode and secret_key:
            try:
                self._channel_crypto = TransportCrypto(str(mode), bytes(secret_key))
            except ValueError as e:
                raise SenderError(f"Sender voice transport crypto: {e}") from e
        if self._channel_dave is not None:
            await self._channel_actions(self._channel_dave.on_session_description(d))

    async def _channel_handle_binary(self, op: int, payload: bytes) -> None:
        dave = self._channel_dave
        if dave is None:
            return
        if op == 25:
            dave.on_external_sender(payload)
        elif op == 27:
            await self._channel_actions(dave.on_proposals(payload))
        elif op in (29, 30) and len(payload) >= 2:
            transition_id = int.from_bytes(payload[:2], "big")
            if op == 29:
                await self._channel_actions(dave.on_commit(transition_id, payload[2:]))
            else:
                await self._channel_actions(dave.on_welcome(transition_id, payload[2:]))
            if self.can_send_voice:
                self.voice_state = "relaying"

    async def _channel_heartbeat(self, interval_ms: float) -> None:
        interval = interval_ms / 1000
        await asyncio.sleep(interval * random.random())
        while True:
            await self._channel_send(3, {
                "t": int(time.time() * 1000), "seq_ack": self._channel_seq,
            })
            await asyncio.sleep(interval)

    def _on_udp_packet(self, data: bytes) -> None:
        if len(data) < 4:
            return
        packet_type = data[1]
        if not 192 <= packet_type <= 223:  # not RTCP
            return
        self.rtcp_received += 1
        if self._udp_logged < 4:
            self._udp_logged += 1
            log.info("sender udp: RTCP type %d size %d", packet_type, len(data))
        # The SFU transport-encrypts RTCP feedback exactly like RTP: the clear
        # RTCP header and sender SSRC are authenticated data and the body is
        # ciphertext. Parsing the raw datagram reads random bytes as NACK
        # sequence numbers and REMB bitrates, so decrypt before walking the
        # compound packet. RR and REMB quantify the egress path, NACKs tell us
        # which packets the SFU missed, and a viewer PLI (PSFB, FMT 1) means it
        # needs an IDR, which only A can produce.
        if self._crypto is None:
            return
        decrypted = self._crypto.decrypt_rtcp(data)
        if decrypted is None:
            self.rtcp_failures += 1
            if self._rtcp_failure_logged < 4:
                self._rtcp_failure_logged += 1
                log.warning(
                    "sender udp: could not decrypt RTCP type %d size %d",
                    packet_type, len(data),
                )
            return
        header, body = decrypted
        plain = header + body
        pos = 0
        while pos + 4 <= len(plain):
            first = plain[pos]
            sub_type = plain[pos + 1]
            if not 192 <= sub_type <= 223:
                break
            length = int.from_bytes(plain[pos + 2:pos + 4], "big")
            end = pos + 4 * (length + 1)
            if end <= pos or end > len(plain):
                break
            body = plain[pos + 4:end]
            fmt = first & 0x1F
            if (sub_type, fmt) not in self._rtcp_seen:
                self._rtcp_seen.add((sub_type, fmt))
                log.info(
                    "sender udp: RTCP type %d fmt %d size %d",
                    sub_type, fmt, end - pos,
                )
            if sub_type == 206 and fmt == 1:
                self.pli_requests += 1
                self._ask_for_keyframe()
            elif sub_type == 206 and fmt == 15:
                self._handle_remb(body)
            elif sub_type == 205 and fmt == 1:
                self._handle_nack(body)
            elif sub_type == 201:
                self._handle_report_block(body)
            elif sub_type == 204 and fmt == 15:
                # Old/non-standard REMB-as-APP encoding, if one shows up.
                self._handle_remb(body, app=True)
            pos = end

    def _handle_nack(self, body: bytes) -> None:
        if len(body) < 12:
            return
        media_ssrc = int.from_bytes(body[4:8], "big")
        if media_ssrc != self.video_ssrc:
            return
        self.nacks_received += 1
        packets: list[bytes] = []
        for pos in range(8, len(body) - 3, 4):
            pid = int.from_bytes(body[pos:pos + 2], "big")
            bitmask = int.from_bytes(body[pos + 2:pos + 4], "big")
            packet = self._retransmit(pid)
            if packet is not None:
                packets.append(packet)
            for bit in range(16):
                if bitmask & (1 << bit):
                    packet = self._retransmit((pid + 1 + bit) & 0xFFFF)
                    if packet is not None:
                        packets.append(packet)
        if packets:
            # Jump ahead of queued media, but keep the requested order.
            self._tx_queue.extendleft(reversed(packets))
            self._tx_event.set()

    def _retransmit(self, seq: int) -> bytes | None:
        entry = self._video_rtx_cache.get(seq)
        if entry is None:
            self.retransmit_misses += 1
            if self.retransmit_misses == 1:
                log.info("sender: RTX requested for uncached seq %d", seq)
            return None
        timestamp, marker, payload = entry
        rtx_seq = self._rtx_seq
        self._rtx_seq = (self._rtx_seq + 1) & 0xFFFF
        self.retransmits += 1
        if self.retransmits == 1:
            log.info("sender: first RTX retransmission (seq %d)", seq)
        # RFC 4588: the RTX payload is the original sequence number followed
        # by the original (already DAVE-encrypted) media payload.
        return self._build_packet(
            self.rtx_ssrc, RTX_PAYLOAD_TYPE, rtx_seq, timestamp,
            struct.pack(">H", seq) + payload, marker=marker,
        )

    def _handle_report_block(self, body: bytes) -> None:
        # RTCP RR: the sender SSRC, then one 24-byte block per media SSRC.
        if len(body) < 4:
            return
        pos = 4
        while pos + 24 <= len(body):
            ssrc = int.from_bytes(body[pos:pos + 4], "big")
            if ssrc == self.video_ssrc:
                self.rr_fraction_lost = body[pos + 4]
                self.rr_cumulative_lost = int.from_bytes(
                    body[pos + 5:pos + 8], "big", signed=True
                )
            pos += 24

    def _handle_remb(self, body: bytes, *, app: bool = False) -> None:
        # REMB is PSFB FMT 15 (draft-alvestrand-rmcat-remb): the sender and
        # media-source SSRCs precede the "REMB" name. Keep the APP variant
        # just in case a server uses the older encoding.
        base = 8 if app else 12
        if len(body) < base + 4 or body[base - 4:base] != b"REMB":
            return
        exp = body[base + 1] >> 2
        mantissa = (
            ((body[base + 1] & 0x03) << 16) | (body[base + 2] << 8) | body[base + 3]
        )
        bitrate = mantissa << exp
        if bitrate != self.remb_bps:
            log.info(
                "sender: SFU bandwidth estimate %d kbps (was %d)",
                bitrate // 1000, self.remb_bps // 1000,
            )
        self.remb_bps = bitrate

    def _ask_for_keyframe(self) -> None:
        now = time.monotonic()
        if now - self._last_pli_at < 1.0:
            return
        self._last_pli_at = now
        if self.on_keyframe_request is not None:
            log.info("sender: asking the source for a keyframe")
            self.on_keyframe_request()

    async def _discover(self, ip: str, port: int, ssrc: int) -> tuple[str, int]:
        loop = asyncio.get_running_loop()
        udp = self._udp = _Udp(self._on_udp_packet)
        await loop.create_datagram_endpoint(lambda: udp, remote_addr=(ip, port))
        transport = udp.transport
        assert transport is not None
        packet = struct.pack(">HHI", 1, 70, ssrc) + b"\x00" * 66
        for _ in range(3):
            transport.sendto(packet)
            try:
                return await asyncio.wait_for(asyncio.shield(udp.discovery), 2)
            except asyncio.TimeoutError:
                continue
        raise SenderError("No reply to UDP IP discovery from the stream server.")

    async def _voice_send(self, op: int, d: Any) -> None:
        assert self._voice_ws is not None
        await self._voice_ws.send_str(json.dumps({"op": op, "d": d}))

    async def _voice_loop(self) -> None:
        assert self._voice_ws is not None
        try:
            async for message in self._voice_ws:
                if message.type == aiohttp.WSMsgType.TEXT:
                    await self._voice_handle_json(json.loads(message.data))
                elif message.type == aiohttp.WSMsgType.BINARY and len(message.data) >= 3:
                    seq = struct.unpack(">H", message.data[:2])[0]
                    self._voice_seq = seq
                    await self._voice_handle_binary(message.data[2], message.data[3:])
        except Exception as e:
            log.warning("sender voice loop error: %s", type(e).__name__)
        finally:
            if not self._closing:
                code = self._voice_ws.close_code
                log.warning("sender voice closed (code %s)", code)
                # The stream voice socket is the media path: frames can no
                # longer reach the SFU, so the relay is pointless.
                self._signal_end(f"stream socket closed (code {code})")

    async def _voice_handle_json(self, payload: dict) -> None:
        op = payload.get("op")
        d = payload.get("d") or {}
        if payload.get("seq") is not None:
            self._voice_seq = payload["seq"]
        if op == 8:
            target = self.target
            assert target is not None
            self._voice_tasks.append(
                asyncio.create_task(self._voice_heartbeat(d["heartbeat_interval"]))
            )
            await self._voice_send(0, {
                "server_id": target.rtc_server_id,
                "channel_id": target.rtc_channel_id,
                "user_id": self.user_id,
                "session_id": self.voice_session_id,
                "token": target.token,
                "video": True,
                "streams": [{"type": "screen", "rid": "100", "quality": 100}],
                "max_dave_protocol_version": 1,
            })
        elif op == 2:
            self.audio_ssrc = int(d.get("ssrc") or 0)
            # Video off first, matching the reference streamer's READY sequence.
            await self._voice_send(12, {
                "audio_ssrc": self.audio_ssrc,
                "video_ssrc": 0,
                "rtx_ssrc": 0,
                "streams": [],
            })
            self._resolve("voice_ready", d)
        elif op == 4:
            await self._on_session_description(d)
            self._resolve("session_description", d)
        elif op == 11:
            if self._dave is not None:
                self._dave.add_recognized_users(d.get("user_ids") or [])
            self._notify_joins(self.on_stream_join, d.get("user_ids"))
        elif op == 13:
            if self._dave is not None and d.get("user_id"):
                self._dave.remove_recognized_user(d["user_id"])
            self._notify_leave(self.on_stream_leave, d.get("user_id"))
        elif op == 15 and not self._sink_wants_logged:
            # The SFU's requested send quality. We forward A's encoder output
            # unchanged, so this is diagnostic only.
            self._sink_wants_logged = True
            log.info("sender: SFU media sink wants %s", json.dumps(d)[:300])
        elif op == 21 and self._dave is not None:
            await self._dave_actions(self._dave.prepare_transition(
                int(d.get("transition_id", 0)), int(d.get("protocol_version", 0))
            ))
        elif op == 22 and self._dave is not None:
            self._dave.execute_transition(int(d.get("transition_id", 0)))
            if self.can_send:
                # Media is allowed once our ratchet exists; signal it.
                await self._voice_send(5, {
                    "speaking": 2,
                    "ssrc": self.audio_ssrc,
                    "delay": 0,
                })
                self.state = "relaying"
                log.info("sender: ratchet ready; speaking signal sent")
        elif op == 24 and self._dave is not None:
            await self._dave_actions(self._dave.on_prepare_epoch(
                int(d.get("epoch", 0)), int(d.get("protocol_version", 0))
            ))

    async def _on_session_description(self, d: dict) -> None:
        mode = d.get("mode")
        secret_key = d.get("secret_key")
        if mode and secret_key:
            try:
                self._crypto = TransportCrypto(str(mode), bytes(secret_key))
            except ValueError as e:
                raise SenderError(f"Sender transport crypto: {e}") from e
        if self._dave is not None:
            await self._dave_actions(self._dave.on_session_description(d))

    async def _voice_handle_binary(self, op: int, payload: bytes) -> None:
        dave = self._dave
        if dave is None:
            return
        if op == 25:
            dave.on_external_sender(payload)
        elif op == 27:
            await self._dave_actions(dave.on_proposals(payload))
        elif op in (29, 30) and len(payload) >= 2:
            transition_id = int.from_bytes(payload[:2], "big")
            if op == 29:
                await self._dave_actions(dave.on_commit(transition_id, payload[2:]))
            else:
                await self._dave_actions(dave.on_welcome(transition_id, payload[2:]))
            if self.can_send:
                self.state = "relaying"

    async def _dave_actions(self, actions) -> None:
        assert self._voice_ws is not None
        for action in actions:
            if action.data is not None:
                await self._voice_send(action.op, action.data)
            elif action.binary is not None:
                await self._voice_ws.send_bytes(bytes([action.op]) + action.binary)

    async def _voice_heartbeat(self, interval_ms: int) -> None:
        interval = interval_ms / 1000
        await asyncio.sleep(interval * random.random())
        while True:
            assert self._voice_ws is not None
            await self._voice_ws.send_str(json.dumps(
                {"op": 3, "d": {"t": int(time.time() * 1000), "seq_ack": self._voice_seq}}
            ))
            await asyncio.sleep(interval)

    def _map_timestamp(self, kind: str, source_ts: int | None, step: int) -> int:
        if kind == "audio":
            ts, offset, last = self._audio_ts, self._audio_ts_offset, self._audio_src_ts
        else:
            ts, offset, last = self._video_ts, self._video_ts_offset, self._video_src_ts
        if source_ts is None:
            ts = (ts + step) & 0xFFFFFFFF
        else:
            if last is not None:
                delta = (source_ts - last) & 0xFFFFFFFF
                if delta >= 0x80000000 or delta > step * 1800:  # backwards or ~minute gap
                    offset = None
            if offset is None:
                offset = (ts - source_ts) & 0xFFFFFFFF
            ts = (source_ts + offset) & 0xFFFFFFFF
            last = source_ts
        if kind == "audio":
            self._audio_ts, self._audio_ts_offset, self._audio_src_ts = ts, offset, last
        else:
            self._video_ts, self._video_ts_offset, self._video_src_ts = ts, offset, last
        return ts

    def _build_packet(self, ssrc: int, payload_type: int, seq: int, timestamp: int, payload: bytes, *, marker: bool) -> bytes:
        assert self._crypto is not None
        header = struct.pack(
            ">BBHII",
            0x80,
            (0x80 if marker else 0) | (payload_type & 0x7F),
            seq & 0xFFFF,
            timestamp & 0xFFFFFFFF,
            ssrc & 0xFFFFFFFF,
        )
        self._counter = (self._counter + 1) & 0xFFFFFFFF
        return self._crypto.encrypt_packet(header, payload, self._counter)

    def _send_rtp(self, ssrc: int, payload_type: int, seq: int, timestamp: int, payload: bytes, *, marker: bool, audio: bool = False) -> None:
        if self._udp is None or self._udp.transport is None or self._crypto is None:
            return
        if ssrc == self.video_ssrc:
            self._video_rtx_cache[seq] = (timestamp, marker, payload)
            if len(self._video_rtx_cache) > RTX_CACHE_PACKETS:
                self._video_rtx_cache.pop(next(iter(self._video_rtx_cache)))
        packet = self._build_packet(
            ssrc, payload_type, seq, timestamp, payload, marker=marker
        )
        # Audio is drained first so a video backlog cannot delay it.
        queue = self._tx_audio if audio else self._tx_queue
        queue.append(packet)
        self._tx_event.set()

    def _pacing_rate(self) -> float:
        rate = float(PACING_BYTES_PER_SEC)
        if self.remb_bps:
            rate = min(rate, max(self.remb_bps / 8.0, PACING_MIN_BYTES_PER_SEC))
        return rate

    def _tx_queue_limit(self) -> int:
        # About TX_QUEUE_MAX_SECONDS of paced output: overload drops whole
        # frames instead of letting latency grow without bound.
        paced = int(self._pacing_rate() * TX_QUEUE_MAX_SECONDS / MAX_RTP_PAYLOAD)
        return min(TX_QUEUE_MAX_PACKETS, max(64, paced))

    async def _stream_writer(self) -> None:
        """Drain the egress queue at a paced rate instead of bursting frames."""
        loop = asyncio.get_running_loop()
        tokens = float(PACING_BURST_BYTES)
        last = loop.time()
        while True:
            queue = self._tx_audio or self._tx_queue
            if not queue:
                self._tx_event.clear()
                await self._tx_event.wait()
                last = loop.time()
                tokens = float(PACING_BURST_BYTES)
                continue
            now = loop.time()
            rate = self._pacing_rate()
            tokens = min(
                float(PACING_BURST_BYTES), tokens + (now - last) * rate
            )
            last = now
            packet = queue[0]
            if tokens < len(packet):
                await asyncio.sleep((len(packet) - tokens) / rate)
                continue
            queue.popleft()
            tokens -= len(packet)
            self._emit(packet)

    def _on_writer_done(self, task: asyncio.Task) -> None:
        if task.cancelled() or self._closing:
            return
        exc = task.exception()
        if exc is not None:
            log.error("sender: egress writer crashed: %s", exc)

    async def _status_loop(self) -> None:
        while not self._closing:
            await asyncio.sleep(30)
            if self._closing:
                return
            log.info("sender status: %s", self.status())

    def _emit(self, packet: bytes) -> None:
        if self._udp is None or self._udp.transport is None:
            return
        self._udp.transport.sendto(packet)
        self.packets_sent += 1
        self.bytes_sent += len(packet)
        now = time.monotonic()
        self._rate_window.append((now, len(packet)))
        cutoff = now - RATE_WINDOW_SECONDS
        while self._rate_window and self._rate_window[0][0] < cutoff:
            self._rate_window.popleft()

    def _current_rate(self) -> float:
        """Recent egress rate in bits per second, over a short window."""
        now = time.monotonic()
        window = self._rate_window
        while window and now - window[0][0] > RATE_WINDOW_SECONDS:
            window.popleft()
        if not window:
            return 0.0
        span = max(now - window[0][0], 0.5)
        return sum(size for _, size in window) * 8.0 / span
