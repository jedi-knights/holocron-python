"""Tests for Record.headers — Issue #9.

The wire codec already round-trips headers (locked by test_wire.py);
this file covers the public surface:

1. Reject outbound records whose header keys start with ``holocron.``
   — that prefix is reserved for broker-internal metadata (see
   wire-v1.md §Reserved header keys).
2. Inbound records with ``holocron.*`` headers decode normally — the
   broker may set them on records it returns.
3. Publish → produce bytes carry the headers unchanged.
"""

from __future__ import annotations

import io

import pytest

from holocron import _wire
from holocron._record import Header, Record
from holocron._transport import TcpTransport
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


class TestReservedPrefixReject:
    @pytest.mark.parametrize(
        "reserved_key",
        [
            "holocron.producer.id",
            "holocron.producer.seq",
            "holocron.object.kind",
            "holocron.",  # exactly the prefix
            "holocron.anything",
        ],
    )
    def test_publish_rejects_reserved_header_keys(self, reserved_key: str) -> None:
        # Arrange
        client, _ = _client(_ok(_wire.OpCode.PRODUCE, (0).to_bytes(8, "big")))
        record = Record(
            value=b"v",
            headers=[Header(key=reserved_key, value=b"anything")],
        )

        # Act / Assert
        with pytest.raises(ValueError, match=r"holocron\."):
            client.publish(PartitionRef("events"), record)
        client.close()

    def test_user_defined_header_keys_are_accepted(self) -> None:
        # Arrange
        client, pipe = _client(_ok(_wire.OpCode.PRODUCE, (0).to_bytes(8, "big")))
        record = Record(
            value=b"v",
            headers=[
                Header(key="content-type", value=b"application/json"),
                Header(key="trace-id", value=b"abcd"),
            ],
        )

        # Act — this must not raise.
        offset = client.publish(PartitionRef("events"), record)

        # Assert — the wire frame carries the headers unchanged.
        pipe.outbound.seek(0)
        _wire.read_frame(pipe.outbound)  # discard handshake
        _, _, payload = _wire.read_frame(pipe.outbound)
        assert payload == _wire.encode_produce_request("events", 0, record)
        assert offset == 0
        client.close()


class TestBrokerInboundHeadersDecodeFine:
    """The broker may set ``holocron.*`` headers on records it returns.

    Decoders must not apply the outbound reject on inbound bytes.
    """

    def test_fetch_decodes_record_with_reserved_header(self) -> None:
        # Arrange — pretend the broker returned a record stamped with
        # the broker-internal producer-id header.
        record = Record(
            value=b"v",
            offset=0,
            headers=[Header(key="holocron.producer.id", value=b"pid-1")],
        )
        canned = _ok(_wire.OpCode.FETCH, _wire.encode_fetch_response([record]))
        client, _ = _client(canned)

        # Act
        got = client.fetch(PartitionRef("events"), 0, 10)

        # Assert — the reserved header survives inbound decode.
        assert len(got) == 1
        assert got[0].headers == [Header(key="holocron.producer.id", value=b"pid-1")]
        client.close()
