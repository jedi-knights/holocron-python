"""Tests for the bounded synchronous read primitive — Issue #7.

Covers the FetchRequest/FetchResponse codec round-trip on the wire layer
and `Client.fetch` end-to-end through a Pipe-backed transport.
"""

from __future__ import annotations

import io

import pytest

from holocron import _wire
from holocron._record import Record
from holocron._transport import TcpTransport
from holocron._wire import Codec
from holocron.client import Client, PartitionRef
from tests.conftest import Pipe


def _ok_handshake() -> bytes:
    buf = io.BytesIO()
    _wire.write_frame(
        buf,
        _wire.OpCode.HANDSHAKE,
        _wire.HANDSHAKE_REQ_ID,
        bytes([_wire.Status.OK, _wire.WIRE_VERSION]),
    )
    return buf.getvalue()


def _ok(op: _wire.OpCode, body: bytes, req_id: int = 1) -> bytes:
    buf = io.BytesIO()
    _wire.write_frame(buf, op, req_id, bytes([_wire.Status.OK]) + body)
    return buf.getvalue()


def _client(canned: bytes) -> tuple[Client, Pipe]:
    pipe = Pipe(inbound=_ok_handshake() + canned)
    transport = TcpTransport.from_stream(pipe)
    return Client(transport), pipe


def _next_frame_after_handshake(pipe: Pipe) -> tuple[_wire.OpCode, bytes]:
    pipe.outbound.seek(0)
    _wire.read_frame(pipe.outbound)
    op, _, payload = _wire.read_frame(pipe.outbound)
    return op, payload


class TestCrc32c:
    """Ground-truth CRC32C vectors — checked against standard test values."""

    @pytest.mark.parametrize(
        ("data", "expected"),
        [
            (b"", 0x00000000),
            (b"a", 0xC1D04330),
            (b"123456789", 0xE3069283),
            (b"The quick brown fox jumps over the lazy dog", 0x22620404),
        ],
    )
    def test_matches_known_vectors(self, data: bytes, expected: int) -> None:
        assert _wire.crc32c(data) == expected


class TestFramedRecordRoundTrip:
    def test_encode_decode_round_trips(self) -> None:
        # Arrange
        record = Record(key=b"k", value=b"hello", offset=7, timestamp=1234)

        # Act
        framed = _wire.encode_framed_record(record)
        decoded, consumed = _wire.decode_framed_record(framed)

        # Assert
        assert consumed == len(framed)
        assert decoded == record

    def test_decode_raises_on_crc_mismatch(self) -> None:
        # Arrange
        record = Record(value=b"x")
        framed = bytearray(_wire.encode_framed_record(record))
        framed[-1] ^= 0xFF  # corrupt the CRC

        # Act / Assert
        with pytest.raises(_wire.WireFormatError, match="CRC"):
            _wire.decode_framed_record(bytes(framed))


class TestFetchResponseWire:
    def test_empty_response_round_trips(self) -> None:
        # Arrange / Act / Assert
        body = _wire.encode_fetch_response([])
        assert _wire.decode_fetch_response(body) == []

    def test_multi_record_response_round_trips_in_order(self) -> None:
        # Arrange
        records = [
            Record(value=b"one", offset=0),
            Record(value=b"two", offset=1),
            Record(value=b"three", offset=2),
        ]

        # Act
        body = _wire.encode_fetch_response(records)
        decoded = _wire.decode_fetch_response(body)

        # Assert
        assert decoded == records

    def test_lz4_codec_rejected_in_v01(self) -> None:
        # Arrange — build a response that declares codec=LZ4.
        body = bytes([Codec.LZ4]) + b"\x00\x00\x00\x00\x00\x00\x00\x00"

        # Act / Assert
        with pytest.raises(NotImplementedError, match="LZ4"):
            _wire.decode_fetch_response(body)


class TestClientFetch:
    def test_sends_canonical_fetch_request(self) -> None:
        # Arrange
        canned = _ok(_wire.OpCode.FETCH, _wire.encode_fetch_response([]))
        client, pipe = _client(canned)

        # Act
        result = client.fetch(PartitionRef("events", 0), from_offset=100, max_records=32)

        # Assert
        assert result == []
        op, payload = _next_frame_after_handshake(pipe)
        assert op == _wire.OpCode.FETCH
        # Issue #7 explicitly specifies AcceptCodec=0 and MaxWaitMs=0 for fetch.
        assert payload == _wire.encode_fetch_request(
            "events",
            partition=0,
            from_offset=100,
            max_records=32,
            max_wait_ms=0,
            accept_codec=Codec.NONE,
        )
        client.close()

    def test_returns_records_in_broker_order(self) -> None:
        # Arrange
        records = [
            Record(value=b"first", offset=2),
            Record(value=b"second", offset=3),
            Record(value=b"third", offset=4),
        ]
        canned = _ok(_wire.OpCode.FETCH, _wire.encode_fetch_response(records))
        client, _ = _client(canned)

        # Act
        got = client.fetch(PartitionRef("events"), from_offset=2, max_records=10)

        # Assert
        assert got == records
        assert [r.offset for r in got] == [2, 3, 4]

    def test_rejects_negative_from_offset(self) -> None:
        # Arrange — we can rely on the precondition before any frame is sent.
        client, _ = _client(b"")

        # Act / Assert
        with pytest.raises(AssertionError, match="from_offset"):
            client.fetch(PartitionRef("events"), from_offset=-1, max_records=1)
