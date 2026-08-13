from __future__ import annotations

import random
import secrets
from dataclasses import dataclass


@dataclass
class IdSource:
    """Deterministic IDs for conformance runs, random IDs for live runs."""

    seed: int | None = None

    def __post_init__(self) -> None:
        self._rng = random.Random(self.seed)
        self._counter = 0

    def new(self, prefix: str) -> str:
        self._counter += 1
        if self.seed is None:
            return f"{prefix}_{secrets.token_hex(8)}"
        return f"{prefix}_{self._counter:06d}_{self._rng.randrange(0, 1_000_000):06d}"

    def token(self) -> str:
        if self.seed is None:
            return secrets.token_urlsafe(32)
        return f"deterministic-{self._rng.getrandbits(256):064x}"
