#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx>=0.27"]
# ///
"""Refresh the vendored wire-v1 fixtures from a pinned Holocron release.

To bump the Holocron contract the SDK is tested against, edit
`HOLOCRON_RELEASE` below, run this script, and commit the resulting
diff under `tests/fixtures/`. CI's `wire-fixtures` job re-runs the
script and fails the build if the committed file drifts from the pin.
"""

from __future__ import annotations

import pathlib
import sys

import httpx

HOLOCRON_RELEASE = "v0.104.0"
URL = (
    f"https://raw.githubusercontent.com/jedi-knights/holocron/"
    f"{HOLOCRON_RELEASE}/docs/wire-v1-fixtures.json"
)
DEST = (
    pathlib.Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "wire-v1-fixtures.json"
)


def main() -> int:
    """Download the fixtures file and write it to the vendored path.

    Returns:
        0 on success, non-zero on fetch/parse failure.
    """
    response = httpx.get(URL, follow_redirects=True, timeout=30.0)
    response.raise_for_status()
    body = response.content
    assert body.startswith(b"{"), "fixture body does not look like JSON"
    DEST.parent.mkdir(parents=True, exist_ok=True)
    DEST.write_bytes(body)
    print(f"refreshed {DEST} from holocron {HOLOCRON_RELEASE} ({len(body)} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
