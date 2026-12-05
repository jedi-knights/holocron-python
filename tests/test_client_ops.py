"""Tests for the Issue #6 Client operations: publish, high_water, create_topic.

These tests use a `Pipe`-backed transport under a real `Client` to assert
that each method puts the canonical wire bytes on the wire, returns the
right broker-echoed value, and surfaces typed exceptions on error status
codes.
"""

from __future__ import annotations

import io

import pytest

from holocron import _wire
from holocron._record import Record
from holocron._transport import TcpTransport
from holocron.client import Client, PartitionRef, TopicSpec
from holocron.errors import (
    InvalidPartitionError,
    TopicExistsError,
    UnknownTopicError,
)
from tests.conftest import Pipe


def _ok_handshake() -> bytes:
    """Canned OK handshake response the broker would send back."""
    buf = io.BytesIO()
    _wire.write_frame(
        buf,
        _wire.OpCode.HANDSHAKE,
        _wire.HANDSHAKE_REQ_ID,
        bytes([_wire.Status.OK, _wire.WIRE_VERSION]),
    )
    return buf.getvalue()


def _ok(op: _wire.OpCode, body: bytes, req_id: int = 1) -> bytes:
    """Build a full `[len][op][reqID][status=OK][body]` frame."""
    buf = io.BytesIO()
    _wire.write_frame(buf, op, req_id, bytes([_wire.Status.OK]) + body)
    return buf.getvalue()


def _err(op: _wire.OpCode, status: int, message: str, req_id: int = 1) -> bytes:
    """Build a full error response frame."""
    buf = io.BytesIO()
    _wire.write_frame(buf, op, req_id, bytes([status]) + _wire.encode_string(message))
    return buf.getvalue()


def _client(canned: bytes) -> tuple[Client, Pipe]:
    """Wire a Client to a Pipe that has already swallowed the handshake."""
    pipe = Pipe(inbound=_ok_handshake() + canned)
    transport = TcpTransport.from_stream(pipe)
    return Client(transport), pipe


def _next_frame_after_handshake(pipe: Pipe) -> tuple[_wire.OpCode, bytes]:
    """Skip past the handshake frame and return the next one the client sent."""
    pipe.outbound.seek(0)
    _wire.read_frame(pipe.outbound)
    op, _, payload = _wire.read_frame(pipe.outbound)
    return op, payload


class TestPublish:
    def test_encodes_produce_request_with_partition_ref_and_returns_offset(self) -> None:
        # Arrange
        client, pipe = _client(_ok(_wire.OpCode.PRODUCE, (42).to_bytes(8, "big", signed=True)))
        record = Record(key=b"k", value=b"v")

        # Act
        offset = client.publish(PartitionRef("events", index=3), record)

        # Assert
        assert offset == 42
        op, payload = _next_frame_after_handshake(pipe)
        assert op == _wire.OpCode.PRODUCE
        assert payload == _wire.encode_produce_request("events", 3, record)
        client.close()

    def test_publish_raises_typed_error_on_unknown_topic(self) -> None:
        # Arrange
        client, _ = _client(_err(_wire.OpCode.PRODUCE, _wire.Status.UNKNOWN_TOPIC, "nope"))

        # Act / Assert
        with pytest.raises(UnknownTopicError):
            client.publish(PartitionRef("missing"), Record(value=b"v"))


class TestHighWater:
    def test_encodes_high_water_request_and_returns_offset(self) -> None:
        # Arrange
        client, pipe = _client(_ok(_wire.OpCode.HIGH_WATER, (1000).to_bytes(8, "big", signed=True)))

        # Act
        hw = client.high_water(PartitionRef("events", index=2))

        # Assert
        assert hw == 1000
        op, payload = _next_frame_after_handshake(pipe)
        assert op == _wire.OpCode.HIGH_WATER
        assert payload == _wire.encode_high_water_request("events", 2)
        client.close()

    def test_high_water_raises_on_invalid_partition(self) -> None:
        # Arrange
        client, _ = _client(
            _err(_wire.OpCode.HIGH_WATER, _wire.Status.INVALID_PARTITION, "no such part")
        )

        # Act / Assert
        with pytest.raises(InvalidPartitionError):
            client.high_water(PartitionRef("events", index=999))


class TestCreateTopic:
    def test_encodes_create_topic_request_and_returns_none(self) -> None:
        # Arrange
        client, pipe = _client(_ok(_wire.OpCode.CREATE_TOPIC, b""))
        spec = TopicSpec(
            name="kv.config",
            partition_count=4,
            retention_ms=0,
            segment_bytes=4096,
            compacted=True,
        )

        # Act
        client.create_topic(spec)

        # Assert
        op, payload = _next_frame_after_handshake(pipe)
        assert op == _wire.OpCode.CREATE_TOPIC
        assert payload == _wire.encode_create_topic_request("kv.config", 4, 0, 4096, True)
        client.close()

    def test_create_topic_raises_on_duplicate(self) -> None:
        # Arrange
        client, _ = _client(_err(_wire.OpCode.CREATE_TOPIC, _wire.Status.TOPIC_EXISTS, "dupe"))

        # Act / Assert
        with pytest.raises(TopicExistsError):
            client.create_topic(TopicSpec(name="dup"))
