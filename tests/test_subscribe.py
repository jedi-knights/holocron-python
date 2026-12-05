"""Tests for the long-lived subscribe stream — Issue #8.

The subscribe generator loops ``fetch`` with ``MaxWaitMs > 0``, yields
each returned record, and advances the cursor using
``records[-1].offset + 1`` so compaction gaps do not stall or
double-deliver.

A pre-loaded Pipe drives the test: each canned FetchResponse frame
represents one broker round-trip. Running out of canned responses ends
the stream via a wire read-EOF, which surfaces as ``WireFormatError``.
"""

from __future__ import annotations

import io

import pytest

from holocron import _wire
from holocron._record import Record
from holocron._transport import TcpTransport
from holocron._wire import WireFormatError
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


def _ok_fetch(records: list[Record], req_id: int = 1) -> bytes:
    buf = io.BytesIO()
    _wire.write_frame(
        buf,
        _wire.OpCode.FETCH,
        req_id,
        bytes([_wire.Status.OK]) + _wire.encode_fetch_response(records),
    )
    return buf.getvalue()


def _client(fetch_batches: list[list[Record]]) -> tuple[Client, Pipe]:
    """Wire a Client with ``len(fetch_batches)`` canned FetchResponses.

    Each batch is stamped with the reqID the SDK will produce — 1, 2, 3,
    ... — so the wire v11 reqID echo-check passes.
    """
    frames = [_ok_fetch(batch, req_id=i) for i, batch in enumerate(fetch_batches, start=1)]
    pipe = Pipe(inbound=_ok_handshake() + b"".join(frames))
    transport = TcpTransport.from_stream(pipe)
    return Client(transport), pipe


def _fetch_requests_sent(pipe: Pipe) -> list[tuple[str, int, int, int, int, int]]:
    """Parse every FetchRequest frame the client put on the wire (skip handshake)."""
    pipe.outbound.seek(0)
    _wire.read_frame(pipe.outbound)  # discard handshake
    out = []
    while True:
        try:
            op, _, payload = _wire.read_frame(pipe.outbound)
        except WireFormatError:
            break
        assert op == _wire.OpCode.FETCH
        out.append(_wire.decode_fetch_request(payload))
    return out


class TestSubscribe:
    def test_yields_records_in_order_across_round_trips(self) -> None:
        # Arrange — two frames: first delivers records 0..2, second delivers 3..4.
        batch_a = [
            Record(value=b"a", offset=0),
            Record(value=b"b", offset=1),
            Record(value=b"c", offset=2),
        ]
        batch_b = [Record(value=b"d", offset=3), Record(value=b"e", offset=4)]
        client, _ = _client([batch_a, batch_b])

        # Act — pull the first five values, then close the generator.
        stream = client.subscribe(PartitionRef("events"), from_offset=0)
        got = [next(stream) for _ in range(5)]
        stream.close()

        # Assert
        assert [(r.value, r.offset) for r in got] == [
            (b"a", 0),
            (b"b", 1),
            (b"c", 2),
            (b"d", 3),
            (b"e", 4),
        ]
        client.close()

    def test_cursor_advances_from_last_offset_not_count(self) -> None:
        """Regression lock for the compaction-gap bug fixed on the Go side.

        Records 0 and 3 survive after compaction (offsets 1, 2 removed).
        Cursor after the first batch must be 4 (last.offset + 1), not 2
        (cursor + len(batch)).
        """
        # Arrange
        batch_with_gap = [Record(value=b"a", offset=0), Record(value=b"d", offset=3)]
        batch_next = [Record(value=b"e", offset=4)]
        client, pipe = _client([batch_with_gap, batch_next])

        # Act — consume 3 records then stop.
        stream = client.subscribe(PartitionRef("events"), from_offset=0)
        got = [next(stream) for _ in range(3)]
        stream.close()

        # Assert — cursor on the second FetchRequest must be 4, not 2.
        requests = _fetch_requests_sent(pipe)
        assert requests[0][2] == 0, "first fetch starts at from_offset=0"
        assert requests[1][2] == 4, "second fetch starts at last.offset + 1"
        assert [r.offset for r in got] == [0, 3, 4]
        client.close()

    def test_empty_fetch_loops_back_without_yielding(self) -> None:
        # Arrange — first fetch is empty (long-poll timeout), second has a record.
        client, pipe = _client([[], [Record(value=b"x", offset=0)]])

        # Act
        stream = client.subscribe(PartitionRef("events"), from_offset=0)
        record = next(stream)
        stream.close()

        # Assert — two round-trips happened, the first yielded nothing.
        requests = _fetch_requests_sent(pipe)
        assert len(requests) == 2
        assert record.value == b"x"
        client.close()

    def test_uses_long_poll_wait(self) -> None:
        # Arrange
        client, pipe = _client([[]])

        # Act
        stream = client.subscribe(PartitionRef("events"), from_offset=0)
        with pytest.raises(WireFormatError):
            # Pump through the single empty response, then the second fetch
            # hits EOF — surfaces as WireFormatError.
            next(stream)
        stream.close()

        # Assert — the first FetchRequest sent MaxWaitMs > 0.
        requests = _fetch_requests_sent(pipe)
        assert requests[0][4] > 0, f"expected MaxWaitMs > 0, got {requests[0][4]}"
        client.close()

    def test_close_before_iteration_is_safe(self) -> None:
        # Arrange
        client, _ = _client([])

        # Act / Assert — closing a never-started generator is a no-op.
        stream = client.subscribe(PartitionRef("events"), from_offset=0)
        stream.close()
        client.close()
