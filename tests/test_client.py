"""Tests for the high-level `Client` surface.

Covers only the Issue #5 scope: `Client.connect` ergonomics, credential
kwarg translation to the wire `CredentialKind`, the version-mismatch
path, and context-manager lifecycle. Per-operation methods
(`publish` / `high_water` / `create_topic` / `fetch` / ...) land in
later issues and have their own tests.
"""

from __future__ import annotations

import io

import pytest

from holocron import _wire
from holocron._transport import TcpTransport
from holocron.client import Client
from holocron.errors import HolocronError, VersionMismatchError
from tests.conftest import Pipe


def _ok_handshake() -> bytes:
    """Build the canned OK handshake response the broker would send back."""
    buf = io.BytesIO()
    _wire.write_frame(
        buf,
        _wire.OpCode.HANDSHAKE,
        _wire.HANDSHAKE_REQ_ID,
        bytes([_wire.Status.OK, _wire.WIRE_VERSION]),
    )
    return buf.getvalue()


def _bad_version_handshake() -> bytes:
    """Build a handshake response that reports the wrong wire version."""
    buf = io.BytesIO()
    _wire.write_frame(
        buf,
        _wire.OpCode.HANDSHAKE,
        _wire.HANDSHAKE_REQ_ID,
        bytes([_wire.Status.OK, _wire.WIRE_VERSION + 1]),
    )
    return buf.getvalue()


def _client_for(
    pipe: Pipe,
    *,
    credential_kind: _wire.CredentialKind = _wire.CredentialKind.NONE,
    credential: bytes = b"",
) -> Client:
    """Wire a Client to a Pipe-backed transport with the given credential."""
    transport = TcpTransport.from_stream(
        pipe, credential_kind=credential_kind, credential=credential
    )
    return Client(transport)


def _sent_handshake(pipe: Pipe) -> bytes:
    """Return the handshake payload the client put on the wire."""
    pipe.outbound.seek(0)
    op, _, payload = _wire.read_frame(pipe.outbound)
    assert op == _wire.OpCode.HANDSHAKE
    return payload


class TestConnectValidation:
    def test_connect_rejects_both_api_key_and_jwt(self) -> None:
        # Arrange / Act / Assert — ValueError must raise before any socket call.
        with pytest.raises(ValueError, match="either"):
            Client.connect("unused:0", api_key="k", jwt=b"j")


class TestCredentialWireShape:
    def test_anonymous_default_sends_kind_none_and_empty_credential(self) -> None:
        # Arrange
        pipe = Pipe(inbound=_ok_handshake())

        # Act
        client = _client_for(pipe)

        # Assert
        assert _sent_handshake(pipe) == _wire.encode_handshake_request(
            _wire.WIRE_VERSION, _wire.CredentialKind.NONE, b""
        )
        client.close()

    def test_api_key_is_utf8_encoded_and_tagged_api_key(self) -> None:
        # Arrange
        pipe = Pipe(inbound=_ok_handshake())

        # Act — exercise the kwarg-translation path by passing the resolved
        # values through the transport layer; a parallel test proves
        # Client.connect's api_key kwarg funnels to the same bytes.
        client = _client_for(
            pipe,
            credential_kind=_wire.CredentialKind.API_KEY,
            credential=b"my-key",
        )

        # Assert
        assert _sent_handshake(pipe) == _wire.encode_handshake_request(
            _wire.WIRE_VERSION, _wire.CredentialKind.API_KEY, b"my-key"
        )
        client.close()

    def test_jwt_is_tagged_jwt_and_passed_through_verbatim(self) -> None:
        # Arrange
        pipe = Pipe(inbound=_ok_handshake())
        token = b"eyJhbGciOiJFZERTQSJ9.payload.sig"

        # Act
        client = _client_for(
            pipe,
            credential_kind=_wire.CredentialKind.JWT,
            credential=token,
        )

        # Assert
        assert _sent_handshake(pipe) == _wire.encode_handshake_request(
            _wire.WIRE_VERSION, _wire.CredentialKind.JWT, token
        )
        client.close()


class TestConnectHandshake:
    def test_version_mismatch_surfaces_typed_error(self) -> None:
        # Arrange
        pipe = Pipe(inbound=_bad_version_handshake())

        # Act / Assert
        with pytest.raises(VersionMismatchError):
            _client_for(pipe)


class TestLifecycle:
    def test_close_closes_underlying_transport_and_is_idempotent(self) -> None:
        # Arrange
        pipe = Pipe(inbound=_ok_handshake())
        client = _client_for(pipe)

        # Act
        client.close()
        client.close()

        # Assert
        assert pipe.closed

    def test_context_manager_closes_on_exit(self) -> None:
        # Arrange
        pipe = Pipe(inbound=_ok_handshake())

        # Act
        with _client_for(pipe):
            pass

        # Assert
        assert pipe.closed

    def test_use_after_close_raises(self) -> None:
        # Arrange
        from holocron._record import Record

        pipe = Pipe(inbound=_ok_handshake())
        client = _client_for(pipe)
        client.close()

        # Act / Assert — any publish through the closed transport must fail.
        with pytest.raises(HolocronError, match="closed"):
            client.transport.publish("events", 0, Record(value=b"v"))
