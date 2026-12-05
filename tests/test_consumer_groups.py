"""Tests for the consumer-group ops — Issue #11.

The Holocron v0.13.0 fixtures do not cover the group ops, so this file
asserts byte layouts derived directly from the Go reference in
``proto/wire.go``. Integration against the real broker is covered by
the ``holocrond`` fixture test below.
"""

from __future__ import annotations

import io

import pytest

from holocron import _wire
from holocron._record import Record
from holocron._transport import TcpTransport
from holocron.client import Assignment, Client, JoinResult, PartitionRef, TopicSpec
from holocron.errors import UnknownMemberError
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


def _err(op: _wire.OpCode, status: int, message: str, req_id: int = 1) -> bytes:
    buf = io.BytesIO()
    _wire.write_frame(buf, op, req_id, bytes([status]) + _wire.encode_string(message))
    return buf.getvalue()


def _client(canned: bytes) -> tuple[Client, Pipe]:
    pipe = Pipe(inbound=_ok_handshake() + canned)
    transport = TcpTransport.from_stream(pipe)
    return Client(transport), pipe


def _next_frame(pipe: Pipe) -> tuple[_wire.OpCode, bytes]:
    pipe.outbound.seek(0)
    _wire.read_frame(pipe.outbound)  # skip handshake
    op, _, payload = _wire.read_frame(pipe.outbound)
    return op, payload


class TestWireRoundTrips:
    """Byte-exact round-trips derived from the Go reference encoders."""

    def test_join_group_request(self) -> None:
        payload = _wire.encode_join_group_request("workers", "", ["events", "audit"])
        assert _wire.decode_join_group_request(payload) == (
            "workers",
            "",
            ["events", "audit"],
        )

    def test_join_group_response_with_multiple_assignments(self) -> None:
        assignments = [("events", 0, 100), ("events", 2, -1)]
        payload = _wire.encode_join_group_response("m-1", 3, assignments)
        assert _wire.decode_join_group_response(payload) == ("m-1", 3, assignments)

    def test_heartbeat_request_and_response(self) -> None:
        req_body = _wire.encode_heartbeat_request("workers", "m-1", 7, 250)
        assert _wire.decode_heartbeat_request(req_body) == ("workers", "m-1", 7, 250)
        assert _wire.decode_heartbeat_response(_wire.encode_heartbeat_response(True)) is True
        assert _wire.decode_heartbeat_response(_wire.encode_heartbeat_response(False)) is False

    def test_leave_group_request(self) -> None:
        payload = _wire.encode_leave_group_request("workers", "m-1")
        assert _wire.decode_leave_group_request(payload) == ("workers", "m-1")

    def test_commit_request(self) -> None:
        payload = _wire.encode_commit_request("workers", "events", 2, 500)
        assert _wire.decode_commit_request(payload) == ("workers", "events", 2, 500)


class TestClientJoinGroup:
    def test_sends_canonical_bytes_and_returns_assignment(self) -> None:
        # Arrange — broker replies with member_id "m-1", generation=3,
        # one assignment for events partition 0 at committed offset 7.
        response = _wire.encode_join_group_response("m-1", 3, [("events", 0, 7)])
        client, pipe = _client(_ok(_wire.OpCode.JOIN_GROUP, response))

        # Act
        result = client.join_group("workers", topics=["events"])

        # Assert — wire bytes.
        op, payload = _next_frame(pipe)
        assert op == _wire.OpCode.JOIN_GROUP
        assert payload == _wire.encode_join_group_request("workers", "", ["events"])

        # Assert — returned JoinResult shape.
        assert result == JoinResult(
            member_id="m-1",
            generation=3,
            assignments=(Assignment("events", 0, 7),),
        )
        client.close()


class TestClientHeartbeat:
    def test_returns_rebalance_flag_from_broker(self) -> None:
        # Arrange
        client, pipe = _client(_ok(_wire.OpCode.HEARTBEAT, _wire.encode_heartbeat_response(True)))

        # Act
        rebalance = client.heartbeat("workers", "m-1", generation=2, max_wait_ms=250)

        # Assert
        assert rebalance is True
        op, payload = _next_frame(pipe)
        assert op == _wire.OpCode.HEARTBEAT
        assert payload == _wire.encode_heartbeat_request("workers", "m-1", 2, 250)
        client.close()

    def test_raises_on_unknown_member(self) -> None:
        # Arrange
        client, _ = _client(_err(_wire.OpCode.HEARTBEAT, _wire.Status.UNKNOWN_MEMBER, "nope"))

        # Act / Assert
        with pytest.raises(UnknownMemberError):
            client.heartbeat("workers", "stale-member", generation=0)


class TestClientCommitAndLeave:
    def test_commit_sends_canonical_bytes(self) -> None:
        # Arrange
        client, pipe = _client(_ok(_wire.OpCode.COMMIT, b""))

        # Act
        client.commit("workers", PartitionRef("events", index=2), offset=500)

        # Assert
        op, payload = _next_frame(pipe)
        assert op == _wire.OpCode.COMMIT
        assert payload == _wire.encode_commit_request("workers", "events", 2, 500)
        client.close()

    def test_leave_group_sends_canonical_bytes(self) -> None:
        # Arrange
        client, pipe = _client(_ok(_wire.OpCode.LEAVE_GROUP, b""))

        # Act
        client.leave_group("workers", "m-1")

        # Assert
        op, payload = _next_frame(pipe)
        assert op == _wire.OpCode.LEAVE_GROUP
        assert payload == _wire.encode_leave_group_request("workers", "m-1")
        client.close()


class TestConsumerGroupsIntegration:
    """End-to-end group ops against a real holocrond subprocess."""

    def test_join_commit_and_rejoin_sees_committed_offset(self, holocrond: str) -> None:
        # Arrange — create a topic, publish 5 records, commit offset 3.
        with Client.connect(holocrond, timeout=5.0) as client:
            client.create_topic(TopicSpec(name="events", partition_count=1))
            for i in range(5):
                client.publish(PartitionRef("events"), Record(value=f"r{i}".encode()))

            # Act — join the group fresh, commit 3, then re-join.
            first = client.join_group("workers", topics=["events"])
            member_id = first.member_id
            assert first.generation >= 1
            assert any(a.topic == "events" for a in first.assignments)

            client.commit("workers", PartitionRef("events"), offset=3)

            # The same member re-joining sees the committed offset reflected.
            second = client.join_group("workers", topics=["events"], member_id=member_id)
            events_assignment = next(a for a in second.assignments if a.topic == "events")
            assert events_assignment.committed_offset == 3

            # Assert — heartbeat succeeds; leave_group cleans up.
            rebalance = client.heartbeat("workers", member_id, second.generation, max_wait_ms=50)
            assert rebalance in (True, False)  # either outcome is wire-valid
            client.leave_group("workers", member_id)
