# Changelog

All notable changes to this project are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.0] — 2026-12-07

### Changed

- **Wire protocol bumped to v12.** The SDK's handshake now emits
  `Version = 12` and the vendored fixture tracks broker v0.104.0.
  Byte-identical to the Go reference. v12 adds queue (0x1A–0x1E,
  0x23) and pub/sub (0x1F–0x22) opcodes; neither is surfaced on the
  client yet — the Python SDK still only speaks the v11-era opcode
  set, which is unchanged in v12.
- **Minimum broker bumped to v0.43.0.** That release widened the
  broker's handshake acceptance to `[v11, v12]`; pre-v0.43 brokers
  reject a v12 handshake with `VersionMismatchError`.

## [0.2.0] — 2026-12-05

### Changed

- **Wire protocol bumped to v11.** Every request and response frame
  now carries a 4-byte reqID after the opcode — layout is
  `[u32 len][u8 op][u32 reqID][payload]`, `len` covers op + reqID +
  payload (minimum 5). `TcpTransport` stamps a per-connection
  monotonic reqID on every non-handshake call and rejects a response
  whose reqID doesn't match as wire corruption. The handshake
  exchange uses `reqID = 0` by convention. v10 brokers now fail the
  handshake with `VersionMismatchError`; pair with holocron broker
  v0.27.0 or later.
- **Broker pin advanced to v0.38.0.** `scripts/refresh_fixtures.py`,
  the vendored `tests/fixtures/wire-v1-fixtures.json`, and the real-
  broker integration tests now exercise holocrond v0.38.0 — the
  latest release at the time of the bump. The wire v1 fixture bodies
  are byte-identical from v0.27 through v0.38 (reqID lives in the
  frame header, not the body); only the `wire_version` field and the
  `HandshakeRequest.Version` byte move from 10 to 11.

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
