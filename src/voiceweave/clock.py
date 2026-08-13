from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass


class Clock:
    def now_ms(self) -> int:
        raise NotImplementedError

    async def sleep_ms(self, delay_ms: int) -> None:
        raise NotImplementedError


class RealClock(Clock):
    def __init__(self) -> None:
        self.started = time.monotonic()

    def now_ms(self) -> int:
        return int((time.monotonic() - self.started) * 1000)

    async def sleep_ms(self, delay_ms: int) -> None:
        await asyncio.sleep(max(0, delay_ms) / 1000)


@dataclass
class VirtualClock(Clock):
    current_ms: int = 0

    def now_ms(self) -> int:
        return self.current_ms

    async def sleep_ms(self, delay_ms: int) -> None:
        self.current_ms += max(0, delay_ms)
        await asyncio.sleep(0)
