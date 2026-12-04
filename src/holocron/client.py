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

from dataclasses import dataclass
from types import TracebackType
from typing import Self

from holocron import _wire
from holocron._record import Record
from holocron._transport import TcpTransport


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
        timeout: float = 5.0,
    ) -> Self:
        """Open a connection to the broker and complete the v1 handshake.

        Args:
            address: Broker endpoint as ``"host:port"``.
            api_key: Optional API-key credential. Mutually exclusive with
                ``jwt``. Encoded as UTF-8 bytes on the wire.
            jwt: Optional JWT credential (raw bytes). Mutually exclusive
                with ``api_key``.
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

        Raises:
            ProtocolError: subclass matching the broker's non-OK status
                (e.g. ``UnknownTopicError``, ``InvalidPartitionError``).
        """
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
