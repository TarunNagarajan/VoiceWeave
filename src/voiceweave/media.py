from __future__ import annotations

import struct


def pcmu_to_pcm16(data: bytes) -> bytes:
    result = bytearray()
    for value in data:
        value = (~value) & 0xFF
        sign = value & 0x80
        exponent = (value >> 4) & 0x07
        mantissa = value & 0x0F
        sample = ((mantissa << 3) + 0x84) << exponent
        sample = 0x84 - sample if sign else sample - 0x84
        result.extend(struct.pack("<h", max(-32768, min(32767, sample))))
    return bytes(result)


def pcm16_to_pcmu(data: bytes) -> bytes:
    if len(data) % 2:
        raise ValueError("PCM16 data must contain complete samples")
    result = bytearray()
    for (sample,) in struct.iter_unpack("<h", data):
        sign = 0x80 if sample < 0 else 0
        value = min(abs(sample), 32635) + 132
        exponent = 7
        for candidate in range(7):
            if value <= (0x1F << (candidate + 3)):
                exponent = candidate
                break
        mantissa = (value >> (exponent + 3)) & 0x0F
        result.append((~(sign | (exponent << 4) | mantissa)) & 0xFF)
    return bytes(result)
