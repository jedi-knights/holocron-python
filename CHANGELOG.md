# Changelog

All notable changes to this project are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] — 2026-12-04

First functional release — low-level synchronous client against the
frozen [Holocron wire v1](https://github.com/jedi-knights/holocron/blob/v0.13.0/docs/wire-v1.md)
contract. Pairs with holocron broker v0.13.0 and is tested against
`wire-v1-fixtures.json` byte-for-byte.

### Added

- `Client.connect(address, *, api_key=None, jwt=None, tls=None, timeout=5.0)` —
  ergonomic entry point. Opens a TCP (or TLS) session and completes the
  wire v10 handshake.
- `Client.publish(PartitionRef, Record) -> int` — append one record,
  return the broker-assigned offset.
- `Client.fetch(PartitionRef, from_offset, max_records) -> list[Record]` —
  bounded synchronous read, non-blocking.
- `Client.subscribe(PartitionRef, from_offset=0) -> Generator[Record, ...]` —
  long-lived tail with long-polling fetches. Advances the cursor using
  `records[-1].offset + 1`, immune to compaction gaps.
- `Client.high_water(PartitionRef) -> int` — next-to-append offset.
- `Client.create_topic(TopicSpec) -> None` — register a topic, with
  partition count, retention, segment bytes, and the compacted flag.
- `Client.join_group(group, topics, member_id="") -> JoinResult`,
  `Client.heartbeat(...)`, `Client.leave_group(...)`,
  `Client.commit(...)` — consumer-group coordination.
- `PartitionRef`, `TopicSpec`, `Record`, `Header`, `JoinResult`,
  `Assignment` — frozen dataclasses for the public types.
- Typed exception hierarchy mapped from broker status codes
  (`UnknownTopicError`, `InvalidPartitionError`, `TopicExistsError`,
  `VersionMismatchError`, `UnauthorizedError`, `ForbiddenError`,
  `RateLimitedError`, `InternalError`, `NotLeaderError`,
  `UnknownMemberError`, `RebalanceNeededError`, `InvalidRequestError`).
- TLS via `ssl.SSLContext` passthrough — mTLS works by loading the
  client cert chain into the context before passing it to `connect`.
- Lower-level primitives for SDK authors who need them: `TcpTransport`,
  `Producer` + `Partitioner` (`DefaultPartitioner` is FNV-1a 32,
  Go-compatible), framed-record CRC32C envelope.

### Tested

- 135 unit + integration tests, all green on Python 3.11 / 3.12 / 3.13.
- Full wire-v1 conformance: 9 fixture types × encode-equals /
  decode-equals / round-trip = 27 subtests.
- Trailing-byte tolerance locked across every decoder.
- Integration smoke test against a real `holocrond` subprocess at the
  pinned release tag.

### Rejected (outbound)

- Header keys starting with `holocron.` — reserved for broker-internal
  metadata per wire-v1 §Reserved header keys. Inbound records keep
  these headers untouched.

### Known gaps

- LZ4 compression on fetch is not shipped; the client always sends
  `AcceptCodec = None`. The broker will not compress the response.
- Idempotent producer stamping (`holocron.producer.id` /
  `holocron.producer.seq`) is not shipped; `publish` is at-least-once.
- No async (`asyncio`) client surface yet — the entire SDK is
  synchronous for v0.1.
