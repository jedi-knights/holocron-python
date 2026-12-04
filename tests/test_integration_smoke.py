"""Smoke test for the holocrond subprocess fixture — Issue #12.

Spins up a real broker from the pinned Holocron release, completes a
handshake, creates a topic, publishes a record, and reads it back via
fetch. Proves the end-to-end wire path is bytes-compatible with the
Go reference implementation.

Skipped when the fixture cannot download the broker binary (offline
CI, missing arch), per the ``holocrond_binary`` fixture's behavior.
"""

from __future__ import annotations

from holocron._record import Record
from holocron.client import Client, PartitionRef, TopicSpec


def test_publish_and_fetch_round_trip_against_real_broker(holocrond: str) -> None:
    """Handshake, create topic, publish, fetch — all over the real wire."""
    # Arrange
    client = Client.connect(holocrond, timeout=5.0)

    try:
        # Act — create a single-partition topic, publish three records.
        client.create_topic(TopicSpec(name="events", partition_count=1))
        offsets = [
            client.publish(PartitionRef("events"), Record(key=b"k", value=v))
            for v in (b"one", b"two", b"three")
        ]

        # Assert — offsets are assigned monotonically from zero.
        assert offsets == [0, 1, 2]
        assert client.high_water(PartitionRef("events")) == 3

        got = client.fetch(PartitionRef("events"), from_offset=0, max_records=10)
        assert [r.value for r in got] == [b"one", b"two", b"three"]
        assert [r.offset for r in got] == [0, 1, 2]
    finally:
        client.close()
