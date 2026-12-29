"""Prefixed Crockford Base32 ULID generator and validator."""

import os
import time
from typing import Literal

type IdPrefix = Literal[
    "proj",
    "goal",
    "run",
    "task",
    "att",
    "agt",
    "host",
    "conn",
    "thr",
    "trn",
    "itm",
    "ws",
    "snap",
    "lease",
    "art",
    "gate",
    "grun",
    "apr",
    "pol",
    "msg",
    "alrt",
    "rec",
    "ext",
    "ntf",
    "pmt",
    "smp",
    "wdef",
    "tmpl",
    "prev",
    "rprop",
    "hnd",
    "cand",
    "pres",
    "tdep",
    "adep",
    "bdg",
    "unalloc",
    "op",
    "evt",
    "aud",
]

VALID_ID_PREFIXES: frozenset[str] = frozenset(
    {
        "proj",
        "goal",
        "run",
        "task",
        "att",
        "agt",
        "host",
        "conn",
        "thr",
        "trn",
        "itm",
        "ws",
        "snap",
        "lease",
        "art",
        "gate",
        "grun",
        "apr",
        "pol",
        "msg",
        "alrt",
        "rec",
        "ext",
        "ntf",
        "pmt",
        "smp",
        "wdef",
        "tmpl",
        "prev",
        "rprop",
        "hnd",
        "cand",
        "pres",
        "tdep",
        "adep",
        "bdg",
        "unalloc",
        "op",
        "evt",
        "aud",
    }
)

_CROCKFORD_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
_CROCKFORD_SET = frozenset(_CROCKFORD_ALPHABET)
_ULID_LENGTH = 26


def _encode_crockford(value: int, length: int) -> str:
    """Encode a non-negative integer into fixed-width Crockford Base32."""
    chars = ["0"] * length
    remaining = value
    for idx in range(length - 1, -1, -1):
        chars[idx] = _CROCKFORD_ALPHABET[remaining & 0x1F]
        remaining >>= 5
    return "".join(chars)


def new_ulid(prefix: IdPrefix, *, timestamp_ms: int | None = None) -> str:
    """Generate a lexicographically sortable prefixed ULID using UTC epoch ms and OS entropy."""
    ms = time.time_ns() // 1_000_000 if timestamp_ms is None else timestamp_ms
    if ms < 0 or ms >= (1 << 48):
        raise ValueError("timestamp_ms must fit in an unsigned 48-bit integer")
    time_part = _encode_crockford(ms, 10)
    random_int = int.from_bytes(os.urandom(10), "big")
    random_part = _encode_crockford(random_int, 16)
    return f"{prefix}_{time_part}{random_part}"


def is_valid_prefixed_ulid(value: str, *, expected_prefix: IdPrefix | None = None) -> bool:
    """Return True if value matches `<prefix>_<26-char Crockford ULID>`."""
    if "_" not in value:
        return False
    prefix, body = value.split("_", 1)
    if prefix not in VALID_ID_PREFIXES:
        return False
    if expected_prefix is not None and prefix != expected_prefix:
        return False
    if len(body) != _ULID_LENGTH:
        return False
    # Spec ULID: first character must be 0..7 so 128 bits do not overflow.
    if body[0] not in "01234567":
        return False
    return all(ch in _CROCKFORD_SET for ch in body)
