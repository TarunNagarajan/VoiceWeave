from __future__ import annotations

import argparse
import asyncio
import base64
import json
from pathlib import Path
from typing import Any

import aiohttp

from .models import redact, sha256
from .protocol import envelope
from .providers import pcm_fixture


class StreamSimulator:
    def __init__(
        self, url: str, *, seed: int = 7, adapter: str = "native", capture: str | Path | None = None
    ):
        self.url = url
        self.seed = seed
        self.adapter = adapter
        self.capture = Path(capture) if capture else None
        self.client_seq = 0
        self.media_seq = 0
        self.connection_id = "con_sim_0001"
        self.session_id: str | None = None
        self.resume_token: str | None = None
        self.received: list[dict[str, Any]] = []

    async def _send(
        self,
        ws: aiohttp.ClientWebSocketResponse[Any],
        type_: str,
        payload: dict[str, Any],
        *,
        session_id: str | None = None,
    ) -> None:
        self.client_seq += 1
        message = envelope(
            type_,
            f"evt_sim_{self.client_seq:06d}",
            self.connection_id,
            self.client_seq,
            payload,
            session_id=session_id,
            logical_ms=self.client_seq * 20,
        )
        await ws.send_str(json.dumps(message, separators=(",", ":")))

    async def _read_available(
        self, ws: aiohttp.ClientWebSocketResponse[Any], timeout: float = 0.02
    ) -> list[dict[str, Any]]:
        result = []
        while True:
            try:
                message = await asyncio.wait_for(ws.receive(), timeout=timeout)
            except asyncio.TimeoutError:
                break
            if message.type != aiohttp.WSMsgType.TEXT:
                break
            data = json.loads(message.data)
            self.received.append(data)
            result.append(data)
            timeout = 0.001
        return result

    async def _send_audio(
        self, ws: aiohttp.ClientWebSocketResponse[Any], frames: tuple[bytes, ...]
    ) -> None:
        for data in frames:
            payload = {
                "media_seq": self.media_seq,
                "pts_ms": self.media_seq * 20,
                "duration_ms": 20,
                "codec": "pcm_s16le",
                "sample_rate_hz": 16000,
                "channels": 1,
                "payload_b64": base64.b64encode(data).decode("ascii"),
                "sha256": sha256(data),
            }
            await self._send(ws, "input.audio", payload, session_id=self.session_id)
            self.media_seq += 1
            await self._read_available(ws)

    async def run(self) -> dict[str, Any]:
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.ws_connect(self.url) as ws:
                await self._send(
                    ws,
                    "session.start",
                    {
                        "protocol": "VW/1",
                        "client": {"name": "voiceweave-sim", "version": "0.1.0"},
                        "input_format": {
                            "codec": "pcm_s16le",
                            "sample_rate_hz": 16000,
                            "channels": 1,
                            "frame_ms": 20,
                        },
                        "output_format": {
                            "codec": "pcm_s16le",
                            "sample_rate_hz": 16000,
                            "channels": 1,
                            "frame_ms": 20,
                        },
                        "capabilities": ["resume", "output_ack", "clear_ack"],
                        "metadata": {"scenario": "parcel-reschedule", "seed": self.seed},
                    },
                )
                initial = await self._read_available(ws, 0.2)
                started = next(
                    (item for item in initial if item.get("type") == "session.started"), None
                )
                if not started:
                    raise RuntimeError("server did not send session.started")
                self.session_id = started["payload"]["session_id"]
                self.resume_token = started["payload"]["resume_token"]
                await self._send_audio(ws, pcm_fixture("friday"))
                # Barge-in is scheduled from an observed first output frame, not from
                # a hidden scenario clock. This makes the interruption a real playback
                # race even on slower Windows CI machines.
                first_audio = False
                for _ in range(40):
                    messages = await self._read_available(ws, 0.05)
                    if any(item.get("type") == "output.audio" for item in messages):
                        first_audio = True
                        break
                    await asyncio.sleep(0.01)
                if not first_audio:
                    raise RuntimeError("simulator did not observe first output audio")
                await self._send(
                    ws,
                    "input.speech_start",
                    {
                        "media_seq": self.media_seq,
                        "pts_ms": self.media_seq * 20,
                        "detector": "fixture_vad",
                        "confidence": 1.0,
                        "duration_ms": 80,
                    },
                    session_id=self.session_id,
                )
                await self._read_available(ws)
                await self._send_audio(ws, pcm_fixture("monday"))
                await asyncio.sleep(0.35)
                await self._read_available(ws, 0.2)
                # Exercise an explicit drop and same-session resume. The server fences old audio;
                # this client intentionally does not replay any server audio.
                await self._send(
                    ws,
                    "stream.status",
                    {"status": "dropped", "reason": "fixture_disconnect"},
                    session_id=self.session_id,
                )
                await asyncio.sleep(0.03)
            if not self.session_id or not self.resume_token:
                raise RuntimeError("missing resume information")
            self.connection_id = "con_sim_0002"
            async with session.ws_connect(self.url) as resumed:
                self.client_seq += 1
                resume = envelope(
                    "session.resume",
                    f"evt_sim_{self.client_seq:06d}",
                    self.connection_id,
                    self.client_seq,
                    {
                        "resume_token": self.resume_token,
                        "last_server_ack": 0,
                        "next_client_seq": self.client_seq + 1,
                        "input_format": {
                            "codec": "pcm_s16le",
                            "sample_rate_hz": 16000,
                            "channels": 1,
                        },
                        "output_format": {
                            "codec": "pcm_s16le",
                            "sample_rate_hz": 16000,
                            "channels": 1,
                        },
                    },
                    session_id=self.session_id,
                    logical_ms=self.media_seq * 20,
                )
                await resumed.send_str(json.dumps(resume, separators=(",", ":")))
                await self._read_available(resumed, 0.3)
                await self._send(
                    resumed,
                    "control.handoff_request",
                    {"reason": "demo_complete"},
                    session_id=self.session_id,
                )
                await asyncio.sleep(0.05)
                await self._read_available(resumed, 0.1)
                await self._send(
                    resumed, "control.end", {"reason": "demo_complete"}, session_id=self.session_id
                )
                await asyncio.sleep(0.15)
                await self._read_available(resumed, 0.2)
        result = {
            "session_id": self.session_id,
            "received": self.received,
            "adapter": "offline_protocol_fixture" if self.adapter == "plivo" else "native",
        }
        if self.capture:
            self.capture.mkdir(parents=True, exist_ok=True)
            (self.capture / "simulator.json").write_text(
                json.dumps(redact(result, privacy="redacted"), indent=2), encoding="utf-8"
            )
        return result


async def run_simulator(
    url: str, adapter: str = "native", capture: str | Path | None = None, seed: int = 7
) -> dict[str, Any]:
    return await StreamSimulator(url, adapter=adapter, capture=capture, seed=seed).run()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="voiceweave-sim")
    parser.add_argument("--url", required=True)
    parser.add_argument("--adapter", choices=["native", "plivo"], default="native")
    parser.add_argument("--capture")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args(argv)
    asyncio.run(run_simulator(args.url, args.adapter, args.capture, args.seed))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
