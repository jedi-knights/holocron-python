"""Wire v1 conformance tests driven by `wire-v1-fixtures.json`.

For every fixture entry, assert all three checks from the conformance
guide: encode-equals, decode-equals, and round-trip. The fixture file is
vendored from the Holocron broker release pinned in
`scripts/refresh_fixtures.py`; drift between the committed copy and that
pin is caught by CI (see Issue #4).
"""

from __future__ import annotations

import base64
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from holocron import _wire
from holocron._record import Header, Record

FIXTURES_PATH = Path(__file__).parent / "fixtures" / "wire-v1-fixtures.json"


def _load_fixtures() -> dict[str, Any]:
    """Load and parse the vendored wire-v1 fixture file.

    Returns:
        The decoded JSON document with `stable_api_version`, `wire_version`,
        and `entries`.
    """
    with FIXTURES_PATH.open("rb") as fh:
        data: dict[str, Any] = json.load(fh)
    assert data.get("stable_api_version") == 1, "fixtures pinned to StableAPIVersion=1"
    assert data.get("wire_version") == 11, "fixtures pinned to WireVersion=11"
    assert isinstance(data["entries"], list) and data["entries"], "no fixtures loaded"
    return data


FIXTURES = _load_fixtures()


def _record_from_struct(struct: dict[str, Any]) -> Record:
    """Build a `Record` from the Go-side struct dict shape in the fixtures."""
    headers = [Header(key=k, value=b"") for k in struct.get("HeaderKeys", [])]
    return Record(
        key=base64.b64decode(struct["Key_b64"]),
        value=base64.b64decode(struct["Value_b64"]),
        offset=struct["Offset"],
        timestamp=struct["Timestamp"],
        headers=headers,
    )


def _record_to_struct(record: Record) -> dict[str, Any]:
    """Project a `Record` into the Go-side struct dict shape used by fixtures."""
    return {
        "HeaderKeys": [h.key for h in record.headers],
        "Key_b64": base64.b64encode(record.key).decode("ascii"),
        "Offset": record.offset,
        "Timestamp": record.timestamp,
        "Value_b64": base64.b64encode(record.value).decode("ascii"),
    }


# For each fixture name: (encode_from_struct, decode_to_struct).
# encode: dict -> bytes. decode: bytes -> dict. Round-trip is symmetric.

Encoder = Callable[[dict[str, Any]], bytes]
Decoder = Callable[[bytes], dict[str, Any]]


def _enc_handshake_request(s: dict[str, Any]) -> bytes:
    return _wire.encode_handshake_request(
        s["Version"],
        _wire.CredentialKind(s["CredentialKind"]),
        base64.b64decode(s["Credential_b64"]),
    )


def _dec_handshake_request(b: bytes) -> dict[str, Any]:
    version, kind, credential = _wire.decode_handshake_request(b)
    return {
        "CredentialKind": int(kind),
        "Credential_b64": base64.b64encode(credential).decode("ascii"),
        "Version": version,
    }


def _enc_produce_request(s: dict[str, Any]) -> bytes:
    return _wire.encode_produce_request(
        s["Topic"], s["Partition"], _record_from_struct(s["Record"])
    )


def _dec_produce_request(b: bytes) -> dict[str, Any]:
    topic, partition, record = _wire.decode_produce_request(b)
    return {
        "Partition": partition,
        "Record": _record_to_struct(record),
        "Topic": topic,
    }


def _enc_produce_response(s: dict[str, Any]) -> bytes:
    return _wire.encode_produce_response(s["Offset"])


def _dec_produce_response(b: bytes) -> dict[str, Any]:
    return {"Offset": _wire.decode_produce_response(b)}


def _enc_fetch_request(s: dict[str, Any]) -> bytes:
    return _wire.encode_fetch_request(
        s["Topic"],
        s["Partition"],
        s["FromOffset"],
        s["MaxRecords"],
        s["MaxWaitMs"],
        s["AcceptCodec"],
    )


def _dec_fetch_request(b: bytes) -> dict[str, Any]:
    topic, partition, from_offset, max_records, max_wait_ms, accept_codec = (
        _wire.decode_fetch_request(b)
    )
    return {
        "AcceptCodec": accept_codec,
        "FromOffset": from_offset,
        "MaxRecords": max_records,
        "MaxWaitMs": max_wait_ms,
        "Partition": partition,
        "Topic": topic,
    }


def _enc_create_topic_request(s: dict[str, Any]) -> bytes:
    return _wire.encode_create_topic_request(
        s["Name"],
        s["PartitionCount"],
        s["RetentionMs"],
        s["SegmentBytes"],
        s["Compacted"],
    )


def _dec_create_topic_request(b: bytes) -> dict[str, Any]:
    name, partition_count, retention_ms, segment_bytes, compacted = (
        _wire.decode_create_topic_request(b)
    )
    return {
        "Compacted": compacted,
        "Name": name,
        "PartitionCount": partition_count,
        "RetentionMs": retention_ms,
        "SegmentBytes": segment_bytes,
    }


def _enc_high_water_request(s: dict[str, Any]) -> bytes:
    return _wire.encode_high_water_request(s["Topic"], s["Partition"])


def _dec_high_water_request(b: bytes) -> dict[str, Any]:
    topic, partition = _wire.decode_high_water_request(b)
    return {"Partition": partition, "Topic": topic}


def _enc_high_water_response(s: dict[str, Any]) -> bytes:
    return _wire.encode_high_water_response(s["HighWater"])


def _dec_high_water_response(b: bytes) -> dict[str, Any]:
    return {"HighWater": _wire.decode_high_water_response(b)}


def _enc_metadata_request(s: dict[str, Any]) -> bytes:
    return _wire.encode_metadata_request(s["Topic"])


def _dec_metadata_request(b: bytes) -> dict[str, Any]:
    return {"Topic": _wire.decode_metadata_request(b)}


def _enc_metadata_response(s: dict[str, Any]) -> bytes:
    return _wire.encode_metadata_response(s["PartitionCount"])


def _dec_metadata_response(b: bytes) -> dict[str, Any]:
    return {"PartitionCount": _wire.decode_metadata_response(b)}


HANDLERS: dict[str, tuple[Encoder, Decoder]] = {
    "HandshakeRequest": (_enc_handshake_request, _dec_handshake_request),
    "ProduceRequest": (_enc_produce_request, _dec_produce_request),
    "ProduceResponse": (_enc_produce_response, _dec_produce_response),
    "FetchRequest": (_enc_fetch_request, _dec_fetch_request),
    "CreateTopicRequest": (_enc_create_topic_request, _dec_create_topic_request),
    "HighWaterRequest": (_enc_high_water_request, _dec_high_water_request),
    "HighWaterResponse": (_enc_high_water_response, _dec_high_water_response),
    "MetadataRequest": (_enc_metadata_request, _dec_metadata_request),
    "MetadataResponse": (_enc_metadata_response, _dec_metadata_response),
}


def _entries() -> list[dict[str, Any]]:
    """Return the fixture entries list for parametrized tests."""
    return list(FIXTURES["entries"])


def _ids(entries: list[dict[str, Any]]) -> list[str]:
    return [e["name"] for e in entries]


@pytest.mark.parametrize("entry", _entries(), ids=_ids(_entries()))
def test_encode_equals(entry: dict[str, Any]) -> None:
    """Encoder output must equal the fixture's `hex` byte-for-byte."""
    encode, _decode = HANDLERS[entry["name"]]
    got = encode(entry["struct"])
    assert got.hex() == entry["hex"], (
        f"{entry['name']} encoder mismatch:\n  want: {entry['hex']}\n  got : {got.hex()}"
    )


@pytest.mark.parametrize("entry", _entries(), ids=_ids(_entries()))
def test_decode_equals(entry: dict[str, Any]) -> None:
    """Decoder output must equal the fixture's `struct` dict."""
    _encode, decode = HANDLERS[entry["name"]]
    raw = bytes.fromhex(entry["hex"])
    assert decode(raw) == entry["struct"], f"{entry['name']} decoder mismatch"


@pytest.mark.parametrize("entry", _entries(), ids=_ids(_entries()))
def test_round_trip(entry: dict[str, Any]) -> None:
    """Decoding then re-encoding must produce the original bytes."""
    encode, decode = HANDLERS[entry["name"]]
    raw = bytes.fromhex(entry["hex"])
    assert encode(decode(raw)).hex() == entry["hex"], f"{entry['name']} round-trip drift"
