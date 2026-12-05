"""Transport — the connection between SDK and broker.

`Transport` is the Strategy interface the `Producer` consumes;
`TcpTransport` is the v1 implementation that speaks the wire protocol
over a TCP socket.
"""

from __future__ import annotations

import socket
import ssl
import threading
from collections.abc import Callable
from types import TracebackType
from typing import Protocol, Self, cast, runtime_checkable

from holocron import _wire
from holocron._record import Record
from holocron.errors import HolocronError, VersionMismatchError


@runtime_checkable
class Transport(Protocol):
    """Strategy interface the Producer calls into.

    Implementations must be safe for concurrent use — one Producer
    instance is typically shared across application threads.
    """

    def publish(self, topic: str, partition: int, record: Record) -> int:
        """Append `record` to the partition, return the broker-assigned offset."""
        ...

    def partitions_for(self, topic: str) -> int:
        """Return the current partition count for `topic`."""
        ...

    def close(self) -> None:
        """Release any underlying resources. Idempotent."""
        ...


class TcpTransport:
    """Speaks the binary wire protocol over a TCP socket.

    Construct via `TcpTransport.connect("host:port")` for normal use,
    or `TcpTransport.from_stream(stream)` when injecting a fake stream
    in tests.
    """

    def __init__(
        self,
        stream: _wire.Stream,
        *,
        close_callback: Callable[[], None] | None = None,
    ) -> None:
        self._stream = stream
        self._close_callback = close_callback or stream.close
        self._lock = threading.Lock()
        self._closed = False
        # Monotonic per-connection reqID counter. Incremented before each
        # non-handshake call so the first real request carries reqID=1;
        # the broker echoes it back in the matching response.
        self._next_req_id = 0

    @classmethod
    def from_stream(
        cls,
        stream: _wire.Stream,
        *,
        credential_kind: _wire.CredentialKind = _wire.CredentialKind.NONE,
        credential: bytes = b"",
        close_callback: Callable[[], None] | None = None,
    ) -> Self:
        """Wrap an already-open stream and perform the handshake."""
        transport = cls(stream, close_callback=close_callback)
        transport._handshake(credential_kind, credential)
        return transport

    @classmethod
    def connect(
        cls,
        address: str,
        *,
        timeout: float = 5.0,
        credential_kind: _wire.CredentialKind = _wire.CredentialKind.NONE,
        credential: bytes = b"",
        tls: ssl.SSLContext | None = None,
    ) -> Self:
        """Open a TCP connection to `address` (`host:port`) and handshake.

        If ``tls`` is supplied the raw socket is wrapped via
        ``tls.wrap_socket(..., server_hostname=host)`` before the
        handshake frame is sent; the wire format inside the tunnel is
        unchanged.
        """
        host, port_str = _split_address(address)
        raw_sock = socket.create_connection((host, int(port_str)), timeout=timeout)
        sock: socket.socket | ssl.SSLSocket = (
            tls.wrap_socket(raw_sock, server_hostname=host) if tls is not None else raw_sock
        )
        stream = cast(_wire.Stream, sock.makefile("rwb"))

        def _close() -> None:
            try:
                stream.close()
            finally:
                sock.close()

        return cls.from_stream(
            stream,
            credential_kind=credential_kind,
            credential=credential,
            close_callback=_close,
        )

    def publish(self, topic: str, partition: int, record: Record) -> int:
        body = self._call(
            _wire.OpCode.PRODUCE,
            _wire.encode_produce_request(topic, partition, record),
        )
        return _wire.decode_produce_response(body)

    def partitions_for(self, topic: str) -> int:
        body = self._call(
            _wire.OpCode.METADATA,
            _wire.encode_metadata_request(topic),
        )
        return _wire.decode_metadata_response(body)

    def fetch(
        self,
        topic: str,
        partition: int,
        from_offset: int,
        max_records: int,
        *,
        max_wait_ms: int = 0,
        accept_codec: _wire.Codec = _wire.Codec.NONE,
    ) -> list[Record]:
        """Read up to ``max_records`` records from ``(topic, partition)``.

        Returns an empty list when ``from_offset`` is at or past the
        high-water mark — never blocks (default ``max_wait_ms=0``).
        """
        body = self._call(
            _wire.OpCode.FETCH,
            _wire.encode_fetch_request(
                topic, partition, from_offset, max_records, max_wait_ms, accept_codec
            ),
        )
        return _wire.decode_fetch_response(body)

    def high_water(self, topic: str, partition: int) -> int:
        """Ask the broker for the next-to-append offset of ``(topic, partition)``."""
        body = self._call(
            _wire.OpCode.HIGH_WATER,
            _wire.encode_high_water_request(topic, partition),
        )
        return _wire.decode_high_water_response(body)

    def create_topic(
        self,
        name: str,
        partition_count: int,
        retention_ms: int,
        segment_bytes: int,
        compacted: bool,
    ) -> None:
        """Register a new topic. Raises ``TopicExistsError`` on duplicate."""
        self._call(
            _wire.OpCode.CREATE_TOPIC,
            _wire.encode_create_topic_request(
                name, partition_count, retention_ms, segment_bytes, compacted
            ),
        )

    def join_group(
        self, group: str, member_id: str, topics: list[str]
    ) -> tuple[str, int, list[tuple[str, int, int]]]:
        """Join a consumer group; return ``(member_id, generation, assignments)``."""
        body = self._call(
            _wire.OpCode.JOIN_GROUP,
            _wire.encode_join_group_request(group, member_id, topics),
        )
        return _wire.decode_join_group_response(body)

    def heartbeat(self, group: str, member_id: str, generation: int, max_wait_ms: int) -> bool:
        """Send a heartbeat; return ``rebalance_needed``."""
        body = self._call(
            _wire.OpCode.HEARTBEAT,
            _wire.encode_heartbeat_request(group, member_id, generation, max_wait_ms),
        )
        return _wire.decode_heartbeat_response(body)

    def leave_group(self, group: str, member_id: str) -> None:
        """Deregister a group member."""
        self._call(
            _wire.OpCode.LEAVE_GROUP,
            _wire.encode_leave_group_request(group, member_id),
        )

    def commit(self, group: str, topic: str, partition: int, offset: int) -> None:
        """Commit ``offset`` as the group's consumed position for the partition."""
        self._call(
            _wire.OpCode.COMMIT,
            _wire.encode_commit_request(group, topic, partition, offset),
        )

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._close_callback()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def _handshake(self, kind: _wire.CredentialKind, credential: bytes) -> None:
        payload = _wire.encode_handshake_request(_wire.WIRE_VERSION, kind, credential)
        body = self._call(_wire.OpCode.HANDSHAKE, payload, skip_closed_check=True)
        version = _wire.decode_handshake_response(body)
        if version != _wire.WIRE_VERSION:
            raise VersionMismatchError(
                _wire.Status.VERSION_MISMATCH,
                f"broker speaks wire version {version}, SDK speaks {_wire.WIRE_VERSION}",
            )

    def _call(
        self,
        op: _wire.OpCode,
        payload: bytes,
        *,
        skip_closed_check: bool = False,
    ) -> bytes:
        with self._lock:
            if self._closed and not skip_closed_check:
                raise HolocronError("transport is closed")
            if op is _wire.OpCode.HANDSHAKE:
                req_id = _wire.HANDSHAKE_REQ_ID
            else:
                self._next_req_id = (self._next_req_id + 1) & 0xFFFFFFFF
                req_id = self._next_req_id
            _wire.write_frame(self._stream, op, req_id, payload)
            self._stream.flush()
            resp_req_id, body = _wire.read_response(self._stream, op)
            if resp_req_id != req_id:
                raise _wire.WireFormatError(
                    f"response reqID {resp_req_id} does not match request reqID {req_id}"
                )
            return body


def _split_address(address: str) -> tuple[str, str]:
    if ":" not in address:
        raise ValueError(f"expected host:port, got {address!r}")
    host, _, port = address.rpartition(":")
    if not host or not port:
        raise ValueError(f"expected host:port, got {address!r}")
    return host, port
