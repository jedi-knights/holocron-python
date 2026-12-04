"""High-level synchronous client — the SDK's public entry point.

`Client` wraps a `TcpTransport` and exposes the ergonomic constructor
shape from Issue #5: `Client.connect("host:port", api_key="...")`,
turning string/byte credentials into the right `CredentialKind` tag on
the wire.

Per-operation methods (publish, high_water, create_topic, fetch,
subscribe, ...) land on this class in later issues and share the same
underlying transport.
"""

from __future__ import annotations

import ssl
from collections.abc import Generator
from dataclasses import dataclass
from types import TracebackType
from typing import Self

from holocron import _wire
from holocron._record import Record
from holocron._transport import TcpTransport

_SUBSCRIBE_MAX_RECORDS = 128
_SUBSCRIBE_MAX_WAIT_MS = 250


@dataclass(frozen=True, slots=True)
class PartitionRef:
    """Addresses one partition of one topic.

    Default ``index=0`` matches single-partition topics, which are the
    common case for topic-exists-but-untuned deployments.
    """

    topic: str
    index: int = 0


@dataclass(frozen=True, slots=True)
class TopicSpec:
    """Describes a topic to be created via ``Client.create_topic``.

    Zeros stand in for "use the broker's default": ``retention_ms=0`` is
    forever retention, ``segment_bytes=0`` is the broker's configured
    segment size.
    """

    name: str
    partition_count: int = 1
    retention_ms: int = 0
    segment_bytes: int = 0
    compacted: bool = False


@dataclass(frozen=True, slots=True)
class Assignment:
    """One partition assigned to a consumer-group member, with its committed offset."""

    topic: str
    partition_index: int
    committed_offset: int


@dataclass(frozen=True, slots=True)
class JoinResult:
    """The outcome of a ``Client.join_group`` call."""

    member_id: str
    generation: int
    assignments: tuple[Assignment, ...]


class Client:
    """Synchronous Holocron client.

    One instance owns one TCP session. Construct via
    `Client.connect(addr, api_key=..., jwt=...)` for normal use, or
    wrap an existing transport via `Client(transport)` when injecting
    a test double.
    """

    def __init__(self, transport: TcpTransport) -> None:
        self._transport = transport

    @property
    def transport(self) -> TcpTransport:
        """The underlying transport — exposed for testing and advanced use."""
        return self._transport

    @classmethod
    def connect(
        cls,
        address: str,
        *,
        api_key: str | None = None,
        jwt: bytes | None = None,
        tls: ssl.SSLContext | None = None,
        timeout: float = 5.0,
    ) -> Self:
        """Open a connection to the broker and complete the v1 handshake.

        Args:
            address: Broker endpoint as ``"host:port"``.
            api_key: Optional API-key credential. Mutually exclusive with
                ``jwt``. Encoded as UTF-8 bytes on the wire.
            jwt: Optional JWT credential (raw bytes). Mutually exclusive
                with ``api_key``.
            tls: Optional ``ssl.SSLContext`` used to wrap the raw socket
                before any wire bytes flow. ``None`` → plain TCP. mTLS
                works by loading the client cert chain into this
                context with ``ctx.load_cert_chain(certfile, keyfile)``.
            timeout: Dial timeout in seconds.

        Returns:
            A connected Client ready for subsequent operations.

        Raises:
            ValueError: If both ``api_key`` and ``jwt`` are supplied.
            VersionMismatchError: If the broker reports a different wire
                version than the SDK speaks.
        """
        kind, credential = cls._credential(api_key=api_key, jwt=jwt)
        transport = TcpTransport.connect(
            address,
            timeout=timeout,
            credential_kind=kind,
            credential=credential,
            tls=tls,
        )
        return cls(transport)

    @staticmethod
    def _credential(
        *, api_key: str | None, jwt: bytes | None
    ) -> tuple[_wire.CredentialKind, bytes]:
        """Resolve the credential kwargs into a wire ``(kind, bytes)`` pair.

        Raises:
            ValueError: If both arguments are provided.
        """
        if api_key is not None and jwt is not None:
            raise ValueError("pass either api_key or jwt, not both")
        if api_key is not None:
            return _wire.CredentialKind.API_KEY, api_key.encode("utf-8")
        if jwt is not None:
            return _wire.CredentialKind.JWT, jwt
        return _wire.CredentialKind.NONE, b""

    def publish(self, partition: PartitionRef, record: Record) -> int:
        """Append ``record`` to ``partition``; return the broker-assigned offset.

        Rejects records whose header keys start with ``holocron.`` —
        that prefix is reserved for broker-internal metadata, per
        wire-v1.md §Reserved header keys.

        Raises:
            ValueError: If any header key uses the reserved ``holocron.``
                prefix.
            ProtocolError: subclass matching the broker's non-OK status
                (e.g. ``UnknownTopicError``, ``InvalidPartitionError``).
        """
        _reject_reserved_headers(record)
        return self._transport.publish(partition.topic, partition.index, record)

    def fetch(
        self,
        partition: PartitionRef,
        from_offset: int,
        max_records: int,
    ) -> list[Record]:
        """Read up to ``max_records`` records from ``partition`` starting at ``from_offset``.

        Bounded synchronous read — returns immediately, empty list if
        nothing is available. For a tailing stream that blocks for new
        writes, see ``Client.subscribe`` (Issue #8).

        Note: v0.1 sends ``AcceptCodec = None``; the broker returns
        records uncompressed. LZ4 support is a follow-up.
        """
        assert from_offset >= 0, f"from_offset must be non-negative: {from_offset}"
        assert max_records > 0, f"max_records must be positive: {max_records}"
        return self._transport.fetch(partition.topic, partition.index, from_offset, max_records)

    def subscribe(
        self, partition: PartitionRef, from_offset: int = 0
    ) -> Generator[Record, None, None]:
        """Stream records from ``partition`` starting at ``from_offset``.

        Long-lived generator: internally loops FetchRequests with a
        non-zero ``MaxWaitMs`` so the broker can long-poll. Yields each
        record as it arrives. Terminates when the caller calls
        ``.close()`` on the generator or the underlying transport dies.

        Advances the cursor using ``records[-1].offset + 1`` — not
        ``cursor + len(records)`` — so compaction gaps do not stall or
        re-deliver records.
        """
        assert from_offset >= 0, f"from_offset must be non-negative: {from_offset}"
        cursor = from_offset
        while True:
            records = self._transport.fetch(
                partition.topic,
                partition.index,
                cursor,
                _SUBSCRIBE_MAX_RECORDS,
                max_wait_ms=_SUBSCRIBE_MAX_WAIT_MS,
            )
            if not records:
                continue
            yield from records
            cursor = records[-1].offset + 1

    def high_water(self, partition: PartitionRef) -> int:
        """Return the next-to-append offset for ``partition``.

        An empty partition reports high-water = 0. The offset of the
        most recently appended record is ``high_water - 1``.
        """
        return self._transport.high_water(partition.topic, partition.index)

    def create_topic(self, spec: TopicSpec) -> None:
        """Register a new topic with the broker.

        Raises:
            TopicExistsError: If a topic with this name already exists.
        """
        self._transport.create_topic(
            spec.name,
            spec.partition_count,
            spec.retention_ms,
            spec.segment_bytes,
            spec.compacted,
        )

    def join_group(self, group: str, topics: list[str], member_id: str = "") -> JoinResult:
        """Join a consumer group and receive the broker's partition assignment.

        Pass ``member_id=""`` on first join; the broker allocates one and
        returns it in ``JoinResult.member_id``. Pass the same member ID
        back on re-join (after a rebalance signal) to stay recognizable.
        """
        raw_member_id, generation, raw_assignments = self._transport.join_group(
            group, member_id, topics
        )
        return JoinResult(
            member_id=raw_member_id,
            generation=generation,
            assignments=tuple(
                Assignment(topic, part, offset) for topic, part, offset in raw_assignments
            ),
        )

    def heartbeat(
        self,
        group: str,
        member_id: str,
        generation: int,
        max_wait_ms: int = 1000,
    ) -> bool:
        """Report liveness; long-poll up to ``max_wait_ms`` for a rebalance signal.

        Returns ``True`` if the broker wants the group to re-join. On
        ``True`` the caller should call ``join_group`` with the same
        ``member_id`` to receive a new assignment.

        Raises:
            UnknownMemberError: If the broker does not recognize the
                ``member_id`` (typically because the group was rebuilt).
            RebalanceNeededError: When the broker signals a rebalance
                via status rather than the flag.
        """
        return self._transport.heartbeat(group, member_id, generation, max_wait_ms)

    def leave_group(self, group: str, member_id: str) -> None:
        """Deregister a member from the consumer group."""
        self._transport.leave_group(group, member_id)

    def commit(self, group: str, partition: PartitionRef, offset: int) -> None:
        """Commit ``offset`` as the group's consumed position for ``partition``.

        A subsequent ``join_group`` returns ``offset`` in that
        partition's ``Assignment.committed_offset``.
        """
        self._transport.commit(group, partition.topic, partition.index, offset)

    def close(self) -> None:
        """Close the underlying transport. Idempotent."""
        self._transport.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


_RESERVED_HEADER_PREFIX = "holocron."


def _reject_reserved_headers(record: Record) -> None:
    """Raise ``ValueError`` if any header key uses the reserved prefix.

    The ``holocron.*`` prefix is reserved for broker-internal metadata,
    per wire-v1.md §Reserved header keys. Clients must not stamp these
    on outbound records — the broker interprets them.
    """
    for header in record.headers:
        if header.key.startswith(_RESERVED_HEADER_PREFIX):
            raise ValueError(
                f"header key {header.key!r} uses the reserved "
                f"{_RESERVED_HEADER_PREFIX!r} prefix — this is for broker use"
            )
