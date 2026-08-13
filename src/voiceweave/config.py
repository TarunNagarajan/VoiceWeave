from __future__ import annotations

import os
import secrets

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10 compatibility from ADR-004.
    import tomli as tomllib
from pathlib import Path
from typing import Any

from .runtime import RuntimeConfig


class ConfigurationError(ValueError):
    pass


def load_config(path: str | Path) -> dict[str, Any]:
    with Path(path).open("rb") as handle:
        data = tomllib.load(handle)
    runtime = data.get("runtime", {})
    positive = {
        "trace_queue_limit": 1024,
        "max_playback_ms": 400,
        "actor_mailbox_limit": 256,
        "actor_safety_reserve": 32,
        "playback_send_timeout_ms": 100,
        "global_tool_limit": 8,
    }
    for name, default in positive.items():
        if int(runtime.get(name, default)) <= 0:
            raise ConfigurationError(f"{name} must be positive and bounded")
    mailbox = int(runtime.get("actor_mailbox_limit", 256))
    reserve = int(runtime.get("actor_safety_reserve", 32))
    if reserve >= mailbox:
        raise ConfigurationError("actor_safety_reserve must be smaller than actor_mailbox_limit")
    resume = int(runtime.get("resume_window_ms", 10000))
    if not 1000 <= resume <= 30000:
        raise ConfigurationError("resume_window_ms must be between 1000 and 30000")
    return data


def runtime_config(data: dict[str, Any], *, privacy: str | None = None) -> RuntimeConfig:
    runtime = data.get("runtime", {})
    providers = data.get("providers", {})
    return RuntimeConfig(
        resume_window_ms=int(runtime.get("resume_window_ms", 10000)),
        privacy=privacy or str(runtime.get("privacy", "redacted")),
        stt_delay_ms=int(providers.get("stt_delay_ms", 40)),
        llm_first_delta_ms=int(providers.get("llm_first_delta_ms", 80)),
        tts_first_chunk_ms=int(providers.get("tts_first_chunk_ms", 60)),
        max_playback_ms=int(runtime.get("max_playback_ms", 400)),
        actor_mailbox_limit=int(runtime.get("actor_mailbox_limit", 256)),
        actor_safety_reserve=int(runtime.get("actor_safety_reserve", 32)),
        playback_send_timeout_ms=int(runtime.get("playback_send_timeout_ms", 100)),
        server_secret=server_secret(data),
        operator_token=operator_token(data),
    )


def server_secret(data: dict[str, Any]) -> bytes:
    env_name = str(data.get("security", {}).get("server_secret_env", "VOICEWEAVE_SERVER_SECRET"))
    configured = os.environ.get(env_name)
    return configured.encode("utf-8") if configured else secrets.token_bytes(32)


def operator_token(data: dict[str, Any]) -> str | None:
    env_name = str(data.get("security", {}).get("operator_token_env", "VOICEWEAVE_OPERATOR_TOKEN"))
    return os.environ.get(env_name)
