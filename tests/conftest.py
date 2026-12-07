"""Shared pytest helpers.

`Pipe` simulates the broker side of a TCP connection: bytes preloaded
into `inbound` are returned by reads, bytes the client writes land in
`outbound`. Lets transport tests assert on the exact bytes the SDK put
on the wire and on what it does with canned responses.

The `holocrond` / `holocrond_binary` fixtures spawn a real broker
subprocess from the pinned Holocron release so integration tests can
run end-to-end against the Go reference implementation.
"""

from __future__ import annotations

import io
import os
import platform
import socket
import subprocess
import tarfile
import time
import urllib.error
import urllib.request
from collections.abc import Generator, Iterator
from pathlib import Path

import pytest

HOLOCRON_RELEASE = "v0.104.0"
HOLOCRON_VERSION = HOLOCRON_RELEASE.lstrip("v")
# Wire version the pinned broker speaks. Bump alongside HOLOCRON_RELEASE.
HOLOCRON_RELEASE_WIRE_VERSION = 12


class Pipe:
    """A duplex byte buffer: tests preload broker responses, inspect client writes."""

    def __init__(self, inbound: bytes = b"") -> None:
        self._inbound = io.BytesIO(inbound)
        self.outbound = io.BytesIO()
        self.closed = False

    def read(self, n: int) -> bytes:
        return self._inbound.read(n)

    def write(self, data: bytes) -> int:
        return self.outbound.write(data)

    def flush(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True


def _holocrond_asset_name() -> str:
    """Return the release-asset filename for the current platform."""
    system = platform.system().lower()
    machine = platform.machine().lower()
    arch = {"x86_64": "amd64", "amd64": "amd64", "arm64": "arm64", "aarch64": "arm64"}.get(machine)
    if system not in {"darwin", "linux"} or arch is None:
        raise RuntimeError(f"unsupported platform: {system}/{machine}")
    return f"holocron_{HOLOCRON_VERSION}_{system}_{arch}.tar.gz"


def _download_holocrond(cache_dir: Path) -> Path:
    """Download and extract the holocrond binary into ``cache_dir``.

    Returns the absolute path to the ``holocrond`` executable.
    """
    asset = _holocrond_asset_name()
    url = f"https://github.com/jedi-knights/holocron/releases/download/{HOLOCRON_RELEASE}/{asset}"
    archive = cache_dir / asset
    binary = cache_dir / "holocrond"
    if binary.exists():
        return binary
    cache_dir.mkdir(parents=True, exist_ok=True)
    urllib.request.urlretrieve(url, archive)
    with tarfile.open(archive, "r:gz") as tf:
        for member in tf.getmembers():
            if Path(member.name).name == "holocrond":
                member.name = "holocrond"  # flatten
                tf.extract(member, cache_dir, filter="data")
                break
    binary.chmod(0o755)
    return binary


def _free_port() -> int:
    """Return a free TCP port on 127.0.0.1 — subject to a tiny race on reuse."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
        return port


def _wait_for_listen(port: int, deadline_sec: float = 10.0) -> None:
    """Poll the TCP port until it accepts connections or the deadline expires."""
    end = time.monotonic() + deadline_sec
    while time.monotonic() < end:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"holocrond did not accept connections on 127.0.0.1:{port}")


@pytest.fixture(scope="session")
def holocrond_binary(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Fetch the pinned holocrond binary into a session-shared cache.

    Honors ``HOLOCRON_BIN`` for local development — point it at a
    pre-built holocrond and the download is skipped entirely.

    Skips the test if the download fails (offline CI, mirror outage),
    or if the SDK's wire version no longer matches the pinned broker's.
    """
    from holocron import _wire

    if _wire.WIRE_VERSION != HOLOCRON_RELEASE_WIRE_VERSION:
        pytest.skip(
            f"SDK speaks wire v{_wire.WIRE_VERSION} but holocrond {HOLOCRON_RELEASE} "
            f"speaks wire v{HOLOCRON_RELEASE_WIRE_VERSION}; bump HOLOCRON_RELEASE in "
            "scripts/refresh_fixtures.py and tests/conftest.py to re-enable."
        )
    env_binary = os.environ.get("HOLOCRON_BIN")
    if env_binary:
        path = Path(env_binary)
        if not path.exists():
            pytest.skip(f"HOLOCRON_BIN points at missing file: {path}")
        return path
    cache = tmp_path_factory.mktemp("holocrond-cache")
    try:
        return _download_holocrond(cache)
    except (urllib.error.URLError, OSError, RuntimeError) as exc:
        pytest.skip(f"could not fetch holocrond {HOLOCRON_RELEASE}: {exc}")


@pytest.fixture
def holocrond(holocrond_binary: Path, tmp_path: Path) -> Generator[str, None, None]:
    """Start a fresh in-memory holocrond on a random free port.

    Yields the listen address as ``"127.0.0.1:<port>"`` for the client
    to dial. Tears down on exit — the ``-memory`` backend means no disk
    state survives.
    """
    port = _free_port()
    address = f"127.0.0.1:{port}"
    proc = subprocess.Popen(
        [str(holocrond_binary), "-memory", "-listen", address],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        _wait_for_listen(port)
        yield address
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=1.0)


def _iter_outputs(proc: subprocess.Popen[bytes]) -> Iterator[bytes]:
    """Drain stdout line-by-line for debugging — unused in the happy path."""
    assert proc.stdout is not None
    while line := proc.stdout.readline():
        yield line
