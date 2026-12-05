# holocron-python

Python SDK for the [Holocron](https://github.com/jedi-knights/holocron) message broker.

![CI](https://github.com/jedi-knights/holocron-python/actions/workflows/ci.yml/badge.svg)
![Maturity](https://img.shields.io/badge/maturity-pre--alpha-orange)
![Python](https://img.shields.io/badge/python-3.11+-3776AB?logo=python&logoColor=white)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> **Status:** Alpha. First PyPI release is `holocron-sdk` 0.1.0 — a synchronous client (`Client.connect` / `publish` / `fetch` / `subscribe` / `high_water` / `create_topic`) tested byte-for-byte against the [Holocron broker](https://github.com/jedi-knights/holocron) v0.13.0 wire v1 contract. The frame layer now speaks wire v11 (per-frame reqID), so it handshakes against broker v0.27.0 or later; the vendored byte-for-byte conformance fixtures still pin to v0.13.0 until the next refresh. Consumer groups, idempotent producer stamping, and LZ4 compression ship in a follow-up release.

## Table of contents

- [Overview](#overview)
- [Features](#features)
- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Configuration](#configuration)
- [Development](#development)
- [Contributing](#contributing)
- [License](#license)

## Overview

Holocron is a Go-native distributed log broker — append-only topics, per-partition strict ordering, replayable consumers, Raft replication. The Go SDK ships in the broker repository.

This repository is the **Python client**. Once the wire protocol stabilises, this package will let Python applications produce records to topics, consume from them (individually or as part of a consumer group), and manage offsets — the same shape as the Go SDK in [`jedi-knights/holocron`](https://github.com/jedi-knights/holocron).

For the broker itself, see the main repository. For an introduction to brokers, topics, and consumer groups, see [What is event-driven architecture?](https://github.com/jedi-knights/holocron/blob/main/docs/eda.md) in the broker repo.

## Features

What's shipped today:

- Synchronous `Producer.send` over TCP — one record per call, returns the broker-assigned offset
- `DefaultPartitioner` — FNV-1a 32-bit of the key (Go-compatible), atomic round-robin for keyless records
- Pluggable `Partitioner` and `Transport` protocols
- Typed exception hierarchy mapped from broker status codes
- Typed package (`py.typed` marker), strict mypy clean
- CI on Python 3.11, 3.12, 3.13

What's planned (tracking the broker capability matrix):

- Batched producer (`PublishBatch` + linger window)
- Idempotent producer (`HeaderProducerID` / `HeaderProducerSeq` stamping)
- LZ4 compression
- Rate-limit and `NotLeader` retry handling
- Consumer with per-partition offset tracking and rewind
- Consumer groups with range-assignment rebalancing
- TLS and mTLS support
- Schema registry client
- `asyncio` API alongside the synchronous one

## Requirements

- Python **3.11 or newer**
- A running [Holocron broker](https://github.com/jedi-knights/holocron) once client functionality lands

## Installation

From PyPI:

```bash
pip install holocron-sdk
```

With `uv`:

```bash
uv add holocron-sdk
```

The **PyPI package is `holocron-sdk`** (the `holocron` name was already taken on PyPI by an unrelated project) but the **import name is `holocron`** — code reads the same across the Go, Python, and planned TypeScript SDKs:

```python
from holocron import Client, Record, PartitionRef
```

From source:

```bash
git clone https://github.com/jedi-knights/holocron-python.git
cd holocron-python
uv sync
```

## Usage

Publish one record to a running broker at `localhost:9092`, then read it back:

```python
from holocron import Client, PartitionRef, Record, TopicSpec

with Client.connect("localhost:9092", api_key="my-key") as c:
    c.create_topic(TopicSpec(name="events", partition_count=1))
    offset = c.publish(
        PartitionRef("events"),
        Record(key=b"user-42", value=b'{"action":"login"}'),
    )
    print(f"appended at offset {offset}")

    records = c.fetch(PartitionRef("events"), from_offset=0, max_records=10)
    for r in records:
        print(r.offset, r.value)
```

For a long-lived tail that blocks for new records, use `c.subscribe(...)` — a generator that advances its cursor via `records[-1].offset + 1`, so compaction gaps never stall or double-deliver.

TLS works by passing an `ssl.SSLContext`:

```python
import ssl

ctx = ssl.create_default_context(cafile="/path/to/ca.pem")
ctx.load_cert_chain("client.pem", "client.key")  # optional mTLS

with Client.connect("broker.example.com:9092", api_key="k", tls=ctx) as c:
    ...
```

Swap in a custom partitioner by passing any object that satisfies the `Partitioner` protocol:

```python
from holocron import Partitioner, Producer, Record, TcpTransport


class FirstPartitionOnly:
    def partition(self, record: Record, num_partitions: int) -> int:
        return 0


with TcpTransport.connect("localhost:9092") as transport:
    producer = Producer(transport, partitioner=FirstPartitionOnly())
    producer.send("events", Record(value=b"hello"))
```

Consumer support is not yet implemented; fetching, subscribing, and consumer groups will land in subsequent releases.

## Configuration

The producer takes its broker address and connection options as constructor arguments — there are no environment variables in v1.

| Setting | Default | Where |
|---|---|---|
| Broker address | required | `TcpTransport.connect("host:port")` |
| Dial timeout (seconds) | `5.0` | `TcpTransport.connect(..., timeout=...)` |
| Credential | anonymous | `TcpTransport.connect(..., credential_kind=..., credential=...)` |
| Partitioner | `DefaultPartitioner()` | `Producer(transport, partitioner=...)` |

TLS, mTLS, and `HOLOCRON_*` environment-variable fallbacks land alongside the consumer in a follow-up release.

## Development

```bash
uv sync --all-groups           # install runtime + dev dependencies
uv run pytest                  # run the test suite
uv run ruff check .            # lint
uv run ruff format --check .   # formatting check
uv run mypy                    # type check
```

Run the full pre-push check in one shot:

```bash
uv run ruff check . && uv run ruff format --check . && uv run mypy && uv run pytest
```

### Wire fixtures

`tests/fixtures/wire-v1-fixtures.json` is vendored from a pinned [Holocron](https://github.com/jedi-knights/holocron) release and driven by `tests/test_conformance.py` and `tests/test_extensibility.py` to prove the SDK's encoders and decoders agree with the frozen wire v1 contract byte-for-byte.

To upgrade the broker contract the SDK is tested against:

1. Edit `HOLOCRON_RELEASE` at the top of `scripts/refresh_fixtures.py` to the new tag.
2. Run `./scripts/refresh_fixtures.py` — it rewrites the vendored fixture file in place.
3. Commit the diff. CI's `wire-fixtures` job re-runs the script and fails on any drift between the pin and the committed file.

## Contributing

Issues and pull requests are welcome. Please read [`CONTRIBUTING.md`](CONTRIBUTING.md) before opening a PR. The short version:

- One PR, one concern; Conventional Commits for the title.
- Add tests with the change.
- Wire-protocol-breaking changes must land in lockstep with the corresponding broker PR.

## License

[MIT](LICENSE).
