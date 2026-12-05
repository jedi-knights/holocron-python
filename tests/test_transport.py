"""Tests for TcpTransport — the wire-protocol-aware adapter."""

from __future__ import annotations

import io

import pytest

from holocron import _wire
from holocron._record import Record
from holocron._transport import TcpTransport
from holocron.errors import HolocronError, UnknownTopicError, VersionMismatchError
from tests.conftest import Pipe


def _ok_response(op: _wire.OpCode, body: bytes, req_id: int = 1) -> bytes:
    """Build a complete `[len][op][reqID][status=OK][body]` frame as the broker would.

    Defaults to ``req_id=1`` — the first non-handshake reqID a fresh
    transport will send. Pass ``req_id=0`` for the handshake response.
    """
    buf = io.BytesIO()
    _wire.write_frame(buf, op, req_id, bytes([_wire.Status.OK]) + body)
    return buf.getvalue()


def _error_response(op: _wire.OpCode, status: int, message: str, req_id: int = 1) -> bytes:
    """Build a complete error response frame."""
    buf = io.BytesIO()
    _wire.write_frame(buf, op, req_id, bytes([status]) + _wire.encode_string(message))
    return buf.getvalue()


def _connect(canned: bytes) -> tuple[TcpTransport, Pipe]:
    """Build a TcpTransport wired to a Pipe that has already swallowed the handshake."""
    handshake_response = _ok_response(
        _wire.OpCode.HANDSHAKE, bytes([_wire.WIRE_VERSION]), req_id=_wire.HANDSHAKE_REQ_ID
    )
    pipe = Pipe(inbound=handshake_response + canned)
    transport = TcpTransport.from_stream(pipe)
    return transport, pipe


class TestHandshake:
    def test_handshake_sends_canonical_anonymous_request_with_req_id_zero(self) -> None:
        _, pipe = _connect(b"")
        pipe.outbound.seek(0)
        op, req_id, payload = _wire.read_frame(pipe.outbound)
        assert op == _wire.OpCode.HANDSHAKE
        assert req_id == 0
        assert payload == _wire.encode_handshake_request(
            _wire.WIRE_VERSION, _wire.CredentialKind.NONE, b""
        )

    def test_handshake_raises_on_version_mismatch(self) -> None:
        bad_version = bytes([_wire.WIRE_VERSION + 1])
        response = _ok_response(_wire.OpCode.HANDSHAKE, bad_version, req_id=_wire.HANDSHAKE_REQ_ID)
        pipe = Pipe(inbound=response)
        with pytest.raises(VersionMismatchError):
            TcpTransport.from_stream(pipe)

    def test_handshake_propagates_broker_error_status(self) -> None:
        response = _error_response(
            _wire.OpCode.HANDSHAKE,
            _wire.Status.UNAUTHORIZED,
            "no creds",
            req_id=_wire.HANDSHAKE_REQ_ID,
        )
        pipe = Pipe(inbound=response)
        with pytest.raises(HolocronError):
            TcpTransport.from_stream(pipe)


class TestReqId:
    def test_non_handshake_calls_use_monotonic_req_id_starting_at_one(self) -> None:
        # Arrange — three canned OK Metadata responses, each echoing the matching reqID.
        canned = b"".join(
            _ok_response(_wire.OpCode.METADATA, (i).to_bytes(4, "big"), req_id=i) for i in (1, 2, 3)
        )
        transport, pipe = _connect(canned)

        # Act — three partition lookups on the same connection.
        for _ in range(3):
            transport.partitions_for("events")

        # Assert — handshake uses reqID=0; subsequent frames are 1, 2, 3 in order.
        pipe.outbound.seek(0)
        _, handshake_req_id, _ = _wire.read_frame(pipe.outbound)
        assert handshake_req_id == 0
        for expected in (1, 2, 3):
            op, req_id, _ = _wire.read_frame(pipe.outbound)
            assert op == _wire.OpCode.METADATA
            assert req_id == expected
        transport.close()

    def test_call_raises_on_req_id_mismatch(self) -> None:
        # Arrange — first non-handshake call expects reqID=1 but the broker echoes 99.
        wrong_reqid_response = _ok_response(
            _wire.OpCode.METADATA, (4).to_bytes(4, "big"), req_id=99
        )
        transport, _ = _connect(wrong_reqid_response)

        # Act / Assert — mismatch is wire corruption, not a status error.
        with pytest.raises(_wire.WireFormatError, match="reqID"):
            transport.partitions_for("events")
        transport.close()


class TestPublish:
    def test_publish_writes_produce_request_and_returns_offset(self) -> None:
        offset_body = (123).to_bytes(8, "big")
        transport, pipe = _connect(_ok_response(_wire.OpCode.PRODUCE, offset_body))
        record = Record(key=b"k", value=b"v")
        try:
            assert transport.publish("events", 2, record) == 123
        finally:
            transport.close()

        # Skip the handshake frame the transport already sent.
        pipe.outbound.seek(0)
        _wire.read_frame(pipe.outbound)
        op, _, payload = _wire.read_frame(pipe.outbound)
        assert op == _wire.OpCode.PRODUCE
        assert payload == _wire.encode_produce_request("events", 2, record)

    def test_publish_raises_typed_error_on_unknown_topic(self) -> None:
        transport, _ = _connect(
            _error_response(_wire.OpCode.PRODUCE, _wire.Status.UNKNOWN_TOPIC, "no topic")
        )
        with pytest.raises(UnknownTopicError):
            transport.publish("missing", 0, Record(value=b"v"))


class TestPartitionsFor:
    def test_partitions_for_returns_count_from_metadata_response(self) -> None:
        count_body = (8).to_bytes(4, "big")
        transport, pipe = _connect(_ok_response(_wire.OpCode.METADATA, count_body))
        assert transport.partitions_for("events") == 8

        pipe.outbound.seek(0)
        _wire.read_frame(pipe.outbound)
        op, _, payload = _wire.read_frame(pipe.outbound)
        assert op == _wire.OpCode.METADATA
        assert payload == _wire.encode_metadata_request("events")

    def test_partitions_for_unknown_topic_raises(self) -> None:
        transport, _ = _connect(
            _error_response(_wire.OpCode.METADATA, _wire.Status.UNKNOWN_TOPIC, "no topic")
        )
        with pytest.raises(UnknownTopicError):
            transport.partitions_for("missing")


class TestLifecycle:
    def test_close_is_idempotent(self) -> None:
        transport, pipe = _connect(b"")
        transport.close()
        transport.close()
        assert pipe.closed

    def test_context_manager_closes_on_exit(self) -> None:
        handshake = _ok_response(
            _wire.OpCode.HANDSHAKE, bytes([_wire.WIRE_VERSION]), req_id=_wire.HANDSHAKE_REQ_ID
        )
        pipe = Pipe(inbound=handshake)
        with TcpTransport.from_stream(pipe):
            pass
        assert pipe.closed

    def test_publish_after_close_raises(self) -> None:
        transport, _ = _connect(b"")
        transport.close()
        with pytest.raises(HolocronError):
            transport.publish("events", 0, Record(value=b"v"))
