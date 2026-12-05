"""Tests for the TLS passthrough — Issue #10.

Verifies the SSLContext kwarg flows from `Client.connect` through
`TcpTransport.connect` and ends up wrapping the raw socket before
anything gets written to the wire.

Driven end-to-end with a loopback TLS listener so the wrap is real,
not a spy on ``wrap_socket``.
"""

from __future__ import annotations

import contextlib
import socket
import ssl
import threading
from collections.abc import Generator
from datetime import UTC
from pathlib import Path

import pytest

from holocron import _wire
from holocron.client import Client

ASSETS = Path(__file__).parent / "fixtures" / "tls"


def _generate_self_signed(tmp_path: Path) -> tuple[Path, Path]:
    """Generate a short-lived self-signed cert for ``localhost``.

    Returns (cert_path, key_path). Uses cryptography (test-only dep).
    """
    from datetime import datetime, timedelta

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(minutes=10))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName("localhost")]),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    cert_path = tmp_path / "cert.pem"
    key_path = tmp_path / "key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    return cert_path, key_path


class _FakeBroker:
    """Minimal TLS-terminating broker that completes the handshake and closes."""

    def __init__(self, cert_path: Path, key_path: Path) -> None:
        self._server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self._server_ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(1)
        self.addr = self._sock.getsockname()
        self.handshake_payload: bytes | None = None
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def _serve(self) -> None:
        try:
            raw, _ = self._sock.accept()
            with self._server_ctx.wrap_socket(raw, server_side=True) as conn:
                # Drain the SDK's HandshakeRequest frame. Wire v11 body is
                # [u8 op][u32 reqID][payload]; reqID is 0 for the handshake.
                frame_len = int.from_bytes(_recv_exact(conn, 4), "big")
                body = _recv_exact(conn, frame_len)
                self.handshake_payload = body[5:]
                # Reply with the matching HandshakeResponse:
                # [op][reqID=0][status OK][wire version].
                response_body = (
                    bytes([_wire.OpCode.HANDSHAKE])
                    + _wire.HANDSHAKE_REQ_ID.to_bytes(4, "big")
                    + bytes([_wire.Status.OK, _wire.WIRE_VERSION])
                )
                frame = len(response_body).to_bytes(4, "big") + response_body
                conn.sendall(frame)
        except OSError:
            pass
        finally:
            with contextlib.suppress(OSError):
                self._sock.close()

    def stop(self) -> None:
        with contextlib.suppress(OSError):
            self._sock.close()


def _recv_exact(sock: ssl.SSLSocket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("broker closed before full read")
        buf.extend(chunk)
    return bytes(buf)


@pytest.fixture
def tls_broker(tmp_path: Path) -> Generator[_FakeBroker, None, None]:
    cert_path, key_path = _generate_self_signed(tmp_path)
    broker = _FakeBroker(cert_path, key_path)
    broker.start()
    yield broker
    broker.stop()


def _client_ctx(cert_path: Path) -> ssl.SSLContext:
    ctx = ssl.create_default_context(cafile=str(cert_path))
    return ctx


class TestTlsPassthrough:
    def test_client_connect_over_tls_completes_handshake(
        self, tls_broker: _FakeBroker, tmp_path: Path
    ) -> None:
        # Arrange — reuse the broker's cert as the client's CA (self-signed).
        cert_path = tmp_path / "cert.pem"
        ctx = _client_ctx(cert_path)
        address = f"localhost:{tls_broker.addr[1]}"

        # Act
        client = Client.connect(address, api_key="k", tls=ctx, timeout=5.0)

        # Assert — the SDK sent its canonical HandshakeRequest through the
        # TLS tunnel, byte-for-byte.
        assert tls_broker.handshake_payload == _wire.encode_handshake_request(
            _wire.WIRE_VERSION,
            _wire.CredentialKind.API_KEY,
            b"k",
        )
        client.close()

    def test_tls_default_is_none_and_falls_back_to_plain_tcp(self) -> None:
        # Arrange / Act — this test just locks the kwarg default; the
        # plain-TCP path is covered elsewhere.
        import inspect

        signature = inspect.signature(Client.connect)
        assert signature.parameters["tls"].default is None

        from holocron._transport import TcpTransport

        signature_t = inspect.signature(TcpTransport.connect)
        assert signature_t.parameters["tls"].default is None
