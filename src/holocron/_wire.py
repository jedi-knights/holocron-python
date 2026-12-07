"""Wire-protocol encoder and decoder.

Byte-for-byte compatible with `github.com/jedi-knights/holocron/proto`
at WireVersion 12. Frame layout:

    [u32 BE body_length][u8 opcode][u32 BE reqID][payload]

``body_length`` covers ``op`` (1) + ``reqID`` (4) + payload, so the
minimum value is 5. The handshake exchange uses ``reqID = 0`` by
convention; every other request carries a per-connection monotonic
reqID that the broker echoes in the matching response.

Responses prefix the body with a 1-byte status. On non-OK status the
remainder is a length-prefixed UTF-8 error message.

Broker compatibility: v12 clients require broker v0.43.0 or later —
that release widened the handshake acceptance to ``[v11, v12]`` and
is the oldest broker that accepts a v12 handshake.
"""

from __future__ import annotations

from enum import IntEnum
from typing import Protocol, runtime_checkable

from holocron._record import Header, Record
from holocron.errors import (
    ForbiddenError,
    HolocronError,
    InternalError,
    InvalidPartitionError,
    InvalidRequestError,
    NotLeaderError,
    ProtocolError,
    RateLimitedError,
    RebalanceNeededError,
    TopicExistsError,
    UnauthorizedError,
    UnknownMemberError,
    UnknownTopicError,
    VersionMismatchError,
)

WIRE_VERSION = 12
MAX_FRAME_BYTES = 64 * 1024 * 1024  # 64 MiB; matches Go maxFrameBytes
_FRAME_HEADER_BYTES = 5  # op(1) + reqID(4); body must be at least this long
HANDSHAKE_REQ_ID = 0  # wire v11 convention — the broker doesn't echo a reqID pre-handshake


class OpCode(IntEnum):
    """Wire opcodes. Names mirror the Go `proto.OpCode` constants."""

    PRODUCE = 0x01
    FETCH = 0x02
    METADATA = 0x03
    CREATE_TOPIC = 0x04
    COMMIT = 0x05
    HANDSHAKE = 0x06
    JOIN_GROUP = 0x07
    HEARTBEAT = 0x08
    LEAVE_GROUP = 0x09
    SYNC = 0x0A
    PRODUCE_BATCH = 0x0B
    HIGH_WATER = 0x0C


class Status(IntEnum):
    """Response status byte. Names mirror the Go `proto.Status` constants."""

    OK = 0x00
    UNKNOWN_TOPIC = 0x10
    INVALID_PARTITION = 0x11
    INVALID_REQUEST = 0x12
    TOPIC_EXISTS = 0x13
    VERSION_MISMATCH = 0x20
    UNKNOWN_MEMBER = 0x30
    REBALANCE_NEEDED = 0x31
    NOT_LEADER = 0x40
    UNAUTHORIZED = 0x50
    FORBIDDEN = 0x51
    RATE_LIMITED = 0x60
    INTERNAL = 0xFF


class CredentialKind(IntEnum):
    """Handshake credential tags. Mirrors Go `proto.CredentialKind`."""

    NONE = 0
    API_KEY = 1
    JWT = 2


class Codec(IntEnum):
    """Records payload codec. Mirrors Go `proto.Codec`."""

    NONE = 0
    LZ4 = 1


_CRC32C_POLY = 0x82F63B78  # Castagnoli, reflected


def _build_crc32c_table() -> tuple[int, ...]:
    """Precompute a 256-entry CRC32C lookup table (Castagnoli, reflected)."""
    table = []
    for i in range(256):
        c = i
        for _ in range(8):
            c = (c >> 1) ^ _CRC32C_POLY if c & 1 else c >> 1
        table.append(c)
    return tuple(table)


_CRC32C_TABLE = _build_crc32c_table()


def crc32c(data: bytes) -> int:
    """Compute the CRC32C (Castagnoli) checksum of ``data``.

    Matches ``hash/crc32.Checksum(data, hash/crc32.MakeTable(crc32.Castagnoli))``
    on the Go side — the broker uses this for framed-record integrity
    on the fetch path.
    """
    c = 0xFFFFFFFF
    for byte in data:
        c = _CRC32C_TABLE[(c ^ byte) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


class WireFormatError(HolocronError):
    """The bytes received from the broker do not parse as a valid frame."""


@runtime_checkable
class Stream(Protocol):
    """The narrow byte-stream interface wire I/O needs.

    Implemented by `io.BytesIO`, by sockets wrapped via `makefile("rwb")`,
    and by the `Pipe` test helper. Defining it explicitly lets us avoid
    the nominal `typing.BinaryIO` ABC (which carries many methods we
    don't use and would force structural-typing escape hatches in tests).
    """

    def read(self, n: int, /) -> bytes: ...

    def write(self, data: bytes, /) -> int: ...

    def flush(self) -> None: ...

    def close(self) -> None: ...


_STATUS_ERRORS: dict[int, type[ProtocolError]] = {
    Status.UNKNOWN_TOPIC: UnknownTopicError,
    Status.INVALID_PARTITION: InvalidPartitionError,
    Status.INVALID_REQUEST: InvalidRequestError,
    Status.TOPIC_EXISTS: TopicExistsError,
    Status.VERSION_MISMATCH: VersionMismatchError,
    Status.UNKNOWN_MEMBER: UnknownMemberError,
    Status.REBALANCE_NEEDED: RebalanceNeededError,
    Status.NOT_LEADER: NotLeaderError,
    Status.UNAUTHORIZED: UnauthorizedError,
    Status.FORBIDDEN: ForbiddenError,
    Status.RATE_LIMITED: RateLimitedError,
    Status.INTERNAL: InternalError,
}


# ----- Primitive encoders -----


def encode_string(s: str) -> bytes:
    """Encode `s` as u32 BE length + UTF-8 bytes."""
    data = s.encode("utf-8")
    return len(data).to_bytes(4, "big") + data


def decode_string(buf: bytes) -> tuple[str, int]:
    """Decode a length-prefixed UTF-8 string. Returns (value, bytes consumed)."""
    if len(buf) < 4:
        raise WireFormatError("short buffer for string length")
    n = int.from_bytes(buf[:4], "big")
    if len(buf) - 4 < n:
        raise WireFormatError(f"string body short: need {n} bytes, have {len(buf) - 4}")
    return buf[4 : 4 + n].decode("utf-8"), 4 + n


def encode_bytes(data: bytes) -> bytes:
    """Encode `data` as u32 BE length + raw bytes."""
    return len(data).to_bytes(4, "big") + data


def decode_bytes(buf: bytes) -> tuple[bytes, int]:
    """Decode a length-prefixed byte string. Returns (value, bytes consumed)."""
    if len(buf) < 4:
        raise WireFormatError("short buffer for bytes length")
    n = int.from_bytes(buf[:4], "big")
    if len(buf) - 4 < n:
        raise WireFormatError(f"bytes body short: need {n} bytes, have {len(buf) - 4}")
    return bytes(buf[4 : 4 + n]), 4 + n


def encode_record(record: Record) -> bytes:
    """Encode a Record using the wire layout shared with the disk log."""
    parts = [
        record.offset.to_bytes(8, "big", signed=True),
        record.timestamp.to_bytes(8, "big", signed=True),
        encode_bytes(record.key),
        encode_bytes(record.value),
        len(record.headers).to_bytes(4, "big"),
    ]
    for header in record.headers:
        parts.append(encode_string(header.key))
        parts.append(encode_bytes(header.value))
    return b"".join(parts)


def decode_record(buf: bytes) -> tuple[Record, int]:
    """Decode a Record. Returns (record, bytes consumed)."""
    if len(buf) < 16:
        raise WireFormatError("short buffer for record header")
    pos = 0
    offset = int.from_bytes(buf[pos : pos + 8], "big", signed=True)
    pos += 8
    timestamp = int.from_bytes(buf[pos : pos + 8], "big", signed=True)
    pos += 8
    key, consumed = decode_bytes(buf[pos:])
    pos += consumed
    value, consumed = decode_bytes(buf[pos:])
    pos += consumed
    if len(buf) - pos < 4:
        raise WireFormatError("short buffer for header count")
    header_count = int.from_bytes(buf[pos : pos + 4], "big")
    pos += 4
    headers: list[Header] = []
    for _ in range(header_count):
        hk, consumed = decode_string(buf[pos:])
        pos += consumed
        hv, consumed = decode_bytes(buf[pos:])
        pos += consumed
        headers.append(Header(key=hk, value=hv))
    return (
        Record(
            offset=offset,
            timestamp=timestamp,
            key=key,
            value=value,
            headers=headers,
        ),
        pos,
    )


# ----- Frame I/O -----


def write_frame(stream: Stream, op: OpCode, req_id: int, payload: bytes) -> None:
    """Write `[u32 BE len][u8 op][u32 BE reqID][payload]` to `stream`.

    ``len`` covers ``op`` + ``reqID`` + ``payload`` (minimum 5). Use
    ``req_id = HANDSHAKE_REQ_ID`` for the handshake exchange; for every
    other request the caller supplies a per-connection monotonic reqID
    that the broker echoes in the matching response.
    """
    assert 0 <= req_id <= 0xFFFFFFFF, f"reqID must fit u32: {req_id}"
    header = (
        (_FRAME_HEADER_BYTES + len(payload)).to_bytes(4, "big")
        + bytes([op])
        + req_id.to_bytes(4, "big")
    )
    stream.write(header)
    if payload:
        stream.write(payload)


def read_frame(stream: Stream) -> tuple[OpCode, int, bytes]:
    """Read a single wire frame. Returns ``(opcode, reqID, payload)``."""
    length_bytes = _read_exact(stream, 4)
    n = int.from_bytes(length_bytes, "big")
    if n < _FRAME_HEADER_BYTES:
        raise WireFormatError(f"short frame ({n} bytes)")
    if n > MAX_FRAME_BYTES:
        raise WireFormatError(f"frame too large ({n} bytes)")
    body = _read_exact(stream, n)
    op = OpCode(body[0])
    req_id = int.from_bytes(body[1:5], "big")
    return op, req_id, bytes(body[5:])


def read_response(stream: Stream, expected_op: OpCode) -> tuple[int, bytes]:
    """Read a response frame, validate the opcode, and return ``(reqID, body)``.

    The caller verifies that the returned reqID matches the request's
    reqID — a wire-corruption check while the broker still processes
    requests serially per connection, and the demultiplexing key when
    pipelining lands.

    Raises a `ProtocolError` subclass when the status byte is not OK.
    """
    op, req_id, payload = read_frame(stream)
    if op != expected_op:
        raise WireFormatError(f"expected opcode 0x{expected_op:02x}, got 0x{op:02x}")
    if not payload:
        raise WireFormatError("response missing status byte")
    status = payload[0]
    body = payload[1:]
    if status == Status.OK:
        return req_id, body
    message = ""
    if body:
        try:
            message, _ = decode_string(body)
        except WireFormatError:
            message = ""
    error_cls = _STATUS_ERRORS.get(status, ProtocolError)
    raise error_cls(status, message)


def _read_exact(stream: Stream, n: int) -> bytes:
    """Read exactly `n` bytes or raise; partial reads from socket-like streams retry."""
    buf = bytearray()
    while len(buf) < n:
        chunk = stream.read(n - len(buf))
        if not chunk:
            raise WireFormatError(f"unexpected EOF: need {n} bytes, got {len(buf)}")
        buf.extend(chunk)
    return bytes(buf)


# ----- Request/response encoders -----


def encode_handshake_request(
    version: int, credential_kind: CredentialKind, credential: bytes
) -> bytes:
    """Encode a HandshakeRequest: `[u8 version][u8 kind][bytes credential]`."""
    assert 0 <= version <= 0xFF, f"version must fit u8: {version}"
    return bytes([version, credential_kind]) + encode_bytes(credential)


def decode_handshake_request(body: bytes) -> tuple[int, CredentialKind, bytes]:
    """Decode a HandshakeRequest body.

    Returns:
        A tuple of ``(version, credential_kind, credential)``.
    """
    if len(body) < 2:
        raise WireFormatError("short HandshakeRequest")
    version = body[0]
    kind = CredentialKind(body[1])
    credential, _ = decode_bytes(body[2:])
    return version, kind, credential


def decode_handshake_response(body: bytes) -> int:
    """Decode a HandshakeResponse body. Returns the broker's wire version byte."""
    if not body:
        raise WireFormatError("empty handshake response")
    return body[0]


def encode_metadata_request(topic: str) -> bytes:
    """Encode a MetadataRequest body — just the topic name as a length-prefixed string."""
    return encode_string(topic)


def decode_metadata_request(body: bytes) -> str:
    """Decode a MetadataRequest body. Returns the topic name."""
    topic, _ = decode_string(body)
    return topic


def encode_metadata_response(partition_count: int) -> bytes:
    """Encode a MetadataResponse body: `[u32 partition_count]`."""
    assert partition_count >= 0, f"partition_count must be non-negative: {partition_count}"
    return partition_count.to_bytes(4, "big")


def decode_metadata_response(body: bytes) -> int:
    """Decode a MetadataResponse body. Returns the partition count."""
    if len(body) < 4:
        raise WireFormatError("short MetadataResponse")
    return int.from_bytes(body[:4], "big")


def encode_produce_request(topic: str, partition: int, record: Record) -> bytes:
    """Encode a ProduceRequest body: `[topic][u32 partition][record]`."""
    return encode_string(topic) + partition.to_bytes(4, "big", signed=True) + encode_record(record)


def decode_produce_request(body: bytes) -> tuple[str, int, Record]:
    """Decode a ProduceRequest body.

    Returns:
        A tuple of ``(topic, partition, record)``.
    """
    topic, consumed = decode_string(body)
    pos = consumed
    if len(body) - pos < 4:
        raise WireFormatError("short ProduceRequest: missing partition")
    partition = int.from_bytes(body[pos : pos + 4], "big", signed=True)
    pos += 4
    record, _ = decode_record(body[pos:])
    return topic, partition, record


def encode_produce_response(offset: int) -> bytes:
    """Encode a ProduceResponse body: `[i64 offset]`."""
    return offset.to_bytes(8, "big", signed=True)


def decode_produce_response(body: bytes) -> int:
    """Decode a ProduceResponse body. Returns the broker-assigned offset."""
    if len(body) < 8:
        raise WireFormatError("short ProduceResponse")
    return int.from_bytes(body[:8], "big", signed=True)


def encode_fetch_request(
    topic: str,
    partition: int,
    from_offset: int,
    max_records: int,
    max_wait_ms: int,
    accept_codec: int,
) -> bytes:
    """Encode a FetchRequest body.

    Layout: ``[topic][u32 partition][i64 from_offset][u32 max_records]
    [u32 max_wait_ms][u8 accept_codec]``.
    """
    assert max_records >= 0, f"max_records must be non-negative: {max_records}"
    assert max_wait_ms >= 0, f"max_wait_ms must be non-negative: {max_wait_ms}"
    assert 0 <= accept_codec <= 0xFF, f"accept_codec must fit u8: {accept_codec}"
    return (
        encode_string(topic)
        + partition.to_bytes(4, "big", signed=True)
        + from_offset.to_bytes(8, "big", signed=True)
        + max_records.to_bytes(4, "big")
        + max_wait_ms.to_bytes(4, "big")
        + bytes([accept_codec])
    )


def decode_fetch_request(body: bytes) -> tuple[str, int, int, int, int, int]:
    """Decode a FetchRequest body.

    Returns:
        A tuple of ``(topic, partition, from_offset, max_records,
        max_wait_ms, accept_codec)``.
    """
    topic, consumed = decode_string(body)
    pos = consumed
    if len(body) - pos < 4 + 8 + 4 + 4 + 1:
        raise WireFormatError("short FetchRequest")
    partition = int.from_bytes(body[pos : pos + 4], "big", signed=True)
    pos += 4
    from_offset = int.from_bytes(body[pos : pos + 8], "big", signed=True)
    pos += 8
    max_records = int.from_bytes(body[pos : pos + 4], "big")
    pos += 4
    max_wait_ms = int.from_bytes(body[pos : pos + 4], "big")
    pos += 4
    accept_codec = body[pos]
    return topic, partition, from_offset, max_records, max_wait_ms, accept_codec


def encode_framed_record(record: Record) -> bytes:
    """Encode a Record in the disk-format envelope: ``[u32 len][body][u32 crc32c]``."""
    body = encode_record(record)
    return len(body).to_bytes(4, "big") + body + crc32c(body).to_bytes(4, "big")


def decode_framed_record(buf: bytes) -> tuple[Record, int]:
    """Decode one framed record. Returns ``(record, total_bytes_consumed)``.

    Validates the CRC32C trailer; raises ``WireFormatError`` on mismatch.
    """
    if len(buf) < 4:
        raise WireFormatError("short framed record: missing body length")
    body_len = int.from_bytes(buf[:4], "big")
    total = 4 + body_len + 4
    if len(buf) < total:
        raise WireFormatError(f"short framed record: need {total} bytes, have {len(buf)}")
    body = buf[4 : 4 + body_len]
    got_crc = int.from_bytes(buf[4 + body_len : total], "big")
    want_crc = crc32c(body)
    if got_crc != want_crc:
        raise WireFormatError(f"framed-record CRC mismatch: got {got_crc:08x} want {want_crc:08x}")
    record, _ = decode_record(body)
    return record, total


def encode_fetch_response(records: list[Record], codec: Codec = Codec.NONE) -> bytes:
    """Encode a FetchResponse body.

    Layout for ``codec = NONE``: ``[u8 codec=0][u32 count]
    [framed_record]*``. Only the uncompressed path is implemented for
    v0.1 — ``codec = LZ4`` raises ``NotImplementedError``.
    """
    if codec is not Codec.NONE:
        raise NotImplementedError("LZ4 FetchResponse codec is not supported in v0.1")
    parts = [bytes([codec]), len(records).to_bytes(4, "big")]
    parts.extend(encode_framed_record(r) for r in records)
    return b"".join(parts)


def decode_fetch_response(body: bytes) -> list[Record]:
    """Decode a FetchResponse body into a list of records.

    Raises ``WireFormatError`` on a framed-record CRC mismatch.
    Rejects the LZ4 codec with ``NotImplementedError`` in v0.1.
    """
    if not body:
        raise WireFormatError("empty FetchResponse")
    codec = Codec(body[0])
    if codec is Codec.LZ4:
        raise NotImplementedError("LZ4 FetchResponse codec is not supported in v0.1")
    if len(body) < 5:
        raise WireFormatError("short FetchResponse: missing count")
    count = int.from_bytes(body[1:5], "big")
    assert count <= MAX_FRAME_BYTES, f"absurd fetch record count: {count}"
    pos = 5
    out: list[Record] = []
    for _ in range(count):
        record, consumed = decode_framed_record(body[pos:])
        out.append(record)
        pos += consumed
    return out


def encode_create_topic_request(
    name: str,
    partition_count: int,
    retention_ms: int,
    segment_bytes: int,
    compacted: bool,
) -> bytes:
    """Encode a CreateTopicRequest body.

    Layout: ``[name][u32 partition_count][i64 retention_ms]
    [i64 segment_bytes][u8 compacted]``.
    """
    assert partition_count >= 0, f"partition_count must be non-negative: {partition_count}"
    return (
        encode_string(name)
        + partition_count.to_bytes(4, "big")
        + retention_ms.to_bytes(8, "big", signed=True)
        + segment_bytes.to_bytes(8, "big", signed=True)
        + bytes([1 if compacted else 0])
    )


def decode_create_topic_request(body: bytes) -> tuple[str, int, int, int, bool]:
    """Decode a CreateTopicRequest body.

    Returns:
        A tuple of ``(name, partition_count, retention_ms, segment_bytes,
        compacted)``.
    """
    name, consumed = decode_string(body)
    pos = consumed
    if len(body) - pos < 4 + 8 + 8 + 1:
        raise WireFormatError("short CreateTopicRequest")
    partition_count = int.from_bytes(body[pos : pos + 4], "big")
    pos += 4
    retention_ms = int.from_bytes(body[pos : pos + 8], "big", signed=True)
    pos += 8
    segment_bytes = int.from_bytes(body[pos : pos + 8], "big", signed=True)
    pos += 8
    compacted = body[pos] != 0
    return name, partition_count, retention_ms, segment_bytes, compacted


def encode_high_water_request(topic: str, partition: int) -> bytes:
    """Encode a HighWaterRequest body: `[topic][u32 partition]`."""
    return encode_string(topic) + partition.to_bytes(4, "big", signed=True)


def decode_high_water_request(body: bytes) -> tuple[str, int]:
    """Decode a HighWaterRequest body. Returns ``(topic, partition)``."""
    topic, consumed = decode_string(body)
    pos = consumed
    if len(body) - pos < 4:
        raise WireFormatError("short HighWaterRequest: missing partition")
    partition = int.from_bytes(body[pos : pos + 4], "big", signed=True)
    return topic, partition


def encode_high_water_response(high_water: int) -> bytes:
    """Encode a HighWaterResponse body: `[i64 high_water]`."""
    return high_water.to_bytes(8, "big", signed=True)


def decode_high_water_response(body: bytes) -> int:
    """Decode a HighWaterResponse body. Returns the high-water offset."""
    if len(body) < 8:
        raise WireFormatError("short HighWaterResponse")
    return int.from_bytes(body[:8], "big", signed=True)


# ----- Consumer-group request/response codecs -----


def encode_join_group_request(group: str, member_id: str, topics: list[str]) -> bytes:
    """Encode a JoinGroupRequest: ``[group str][member_id str][u32 count][topic str]*``."""
    parts = [encode_string(group), encode_string(member_id), len(topics).to_bytes(4, "big")]
    parts.extend(encode_string(t) for t in topics)
    return b"".join(parts)


def decode_join_group_request(body: bytes) -> tuple[str, str, list[str]]:
    """Decode a JoinGroupRequest body."""
    group, consumed = decode_string(body)
    pos = consumed
    member_id, consumed = decode_string(body[pos:])
    pos += consumed
    if len(body) - pos < 4:
        raise WireFormatError("short JoinGroupRequest: missing topic count")
    count = int.from_bytes(body[pos : pos + 4], "big")
    pos += 4
    topics: list[str] = []
    for _ in range(count):
        topic, consumed = decode_string(body[pos:])
        pos += consumed
        topics.append(topic)
    return group, member_id, topics


def encode_join_group_response(
    member_id: str,
    generation: int,
    assignments: list[tuple[str, int, int]],
) -> bytes:
    """Encode a JoinGroupResponse body.

    Each assignment is ``(topic, partition, committed_offset)``.
    """
    parts = [
        encode_string(member_id),
        generation.to_bytes(4, "big"),
        len(assignments).to_bytes(4, "big"),
    ]
    for topic, partition, committed_offset in assignments:
        parts.append(encode_string(topic))
        parts.append(partition.to_bytes(4, "big", signed=True))
        parts.append(committed_offset.to_bytes(8, "big", signed=True))
    return b"".join(parts)


def decode_join_group_response(
    body: bytes,
) -> tuple[str, int, list[tuple[str, int, int]]]:
    """Decode a JoinGroupResponse body.

    Returns ``(member_id, generation, assignments)`` where each
    assignment is ``(topic, partition, committed_offset)``.
    """
    member_id, consumed = decode_string(body)
    pos = consumed
    if len(body) - pos < 8:
        raise WireFormatError("short JoinGroupResponse")
    generation = int.from_bytes(body[pos : pos + 4], "big")
    pos += 4
    count = int.from_bytes(body[pos : pos + 4], "big")
    pos += 4
    assignments: list[tuple[str, int, int]] = []
    for _ in range(count):
        topic, consumed = decode_string(body[pos:])
        pos += consumed
        if len(body) - pos < 12:
            raise WireFormatError("short JoinGroupResponse assignment")
        partition = int.from_bytes(body[pos : pos + 4], "big", signed=True)
        pos += 4
        committed_offset = int.from_bytes(body[pos : pos + 8], "big", signed=True)
        pos += 8
        assignments.append((topic, partition, committed_offset))
    return member_id, generation, assignments


def encode_heartbeat_request(
    group: str, member_id: str, generation: int, max_wait_ms: int
) -> bytes:
    """Encode a HeartbeatRequest body."""
    return (
        encode_string(group)
        + encode_string(member_id)
        + generation.to_bytes(4, "big")
        + max_wait_ms.to_bytes(4, "big")
    )


def decode_heartbeat_request(body: bytes) -> tuple[str, str, int, int]:
    """Decode a HeartbeatRequest body into ``(group, member_id, generation, max_wait_ms)``."""
    group, consumed = decode_string(body)
    pos = consumed
    member_id, consumed = decode_string(body[pos:])
    pos += consumed
    if len(body) - pos < 8:
        raise WireFormatError("short HeartbeatRequest")
    generation = int.from_bytes(body[pos : pos + 4], "big")
    pos += 4
    max_wait_ms = int.from_bytes(body[pos : pos + 4], "big")
    return group, member_id, generation, max_wait_ms


def encode_heartbeat_response(rebalance_needed: bool) -> bytes:
    """Encode a HeartbeatResponse body: ``[u8 rebalance_needed]``."""
    return bytes([1 if rebalance_needed else 0])


def decode_heartbeat_response(body: bytes) -> bool:
    """Decode a HeartbeatResponse body. Returns ``rebalance_needed``."""
    if not body:
        raise WireFormatError("short HeartbeatResponse")
    return body[0] != 0


def encode_leave_group_request(group: str, member_id: str) -> bytes:
    """Encode a LeaveGroupRequest body: ``[group str][member_id str]``."""
    return encode_string(group) + encode_string(member_id)


def decode_leave_group_request(body: bytes) -> tuple[str, str]:
    """Decode a LeaveGroupRequest body into ``(group, member_id)``."""
    group, consumed = decode_string(body)
    pos = consumed
    member_id, _ = decode_string(body[pos:])
    return group, member_id


def encode_commit_request(group: str, topic: str, partition: int, offset: int) -> bytes:
    """Encode a CommitRequest body.

    Layout: ``[group str][topic str][u32 partition][i64 offset]``.
    """
    return (
        encode_string(group)
        + encode_string(topic)
        + partition.to_bytes(4, "big", signed=True)
        + offset.to_bytes(8, "big", signed=True)
    )


def decode_commit_request(body: bytes) -> tuple[str, str, int, int]:
    """Decode a CommitRequest body into ``(group, topic, partition, offset)``."""
    group, consumed = decode_string(body)
    pos = consumed
    topic, consumed = decode_string(body[pos:])
    pos += consumed
    if len(body) - pos < 12:
        raise WireFormatError("short CommitRequest")
    partition = int.from_bytes(body[pos : pos + 4], "big", signed=True)
    pos += 4
    offset = int.from_bytes(body[pos : pos + 8], "big", signed=True)
    return group, topic, partition, offset
