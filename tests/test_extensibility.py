"""Trailing-byte tolerance tests.

Wire v1's extension policy allows later broker revisions to append new
fields to any request/response body. A v1 decoder MUST read the known
prefix and ignore any trailing bytes — mirroring
`proto/extensibility_test.go` on the Go side.

For every fixture, decode the canonical bytes with 16 arbitrary bytes
appended and assert the result matches the decoding of the original
bytes. If a decoder fails this test, it is checking `len(body) == N`
where it should be checking `len(body) >= N`.
"""

from __future__ import annotations

from typing import Any

import pytest

from tests.test_conformance import FIXTURES, HANDLERS

_TRAILING_BYTES = bytes.fromhex("deadbeefcafebabe0011223344556677")
assert len(_TRAILING_BYTES) == 16, "extensibility suffix must be 16 bytes"


def _entries() -> list[dict[str, Any]]:
    return list(FIXTURES["entries"])


def _ids(entries: list[dict[str, Any]]) -> list[str]:
    return [e["name"] for e in entries]


@pytest.mark.parametrize("entry", _entries(), ids=_ids(_entries()))
def test_decoder_ignores_trailing_bytes(entry: dict[str, Any]) -> None:
    """Appending unknown bytes must not change the decoded value."""
    _encode, decode = HANDLERS[entry["name"]]
    canonical = bytes.fromhex(entry["hex"])

    baseline = decode(canonical)
    extended = decode(canonical + _TRAILING_BYTES)

    assert extended == baseline, (
        f"{entry['name']} decoder changed when 16 unknown bytes were appended"
    )
