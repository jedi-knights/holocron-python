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

from types import TracebackType
from typing import Self

from holocron import _wire
from holocron._transport import TcpTransport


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
