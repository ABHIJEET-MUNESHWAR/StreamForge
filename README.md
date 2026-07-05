# StreamForge

[![CI](https://github.com/ABHIJEET-MUNESHWAR/StreamForge/actions/workflows/ci.yml/badge.svg)](https://github.com/ABHIJEET-MUNESHWAR/StreamForge/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-1.95.0-orange.svg)](https://www.rust-lang.org)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](#license)
[![Stars](https://img.shields.io/github/stars/ABHIJEET-MUNESHWAR/StreamForge?style=social)](https://github.com/ABHIJEET-MUNESHWAR/StreamForge/stargazers)
[![Issues](https://img.shields.io/github/issues/ABHIJEET-MUNESHWAR/StreamForge.svg)](https://github.com/ABHIJEET-MUNESHWAR/StreamForge/issues)
[![Last commit](https://img.shields.io/github/last-commit/ABHIJEET-MUNESHWAR/StreamForge.svg)](https://github.com/ABHIJEET-MUNESHWAR/StreamForge/commits)

**StreamForge** is a production-grade streaming ingestion engine written in Rust. It
buffers high-volume event streams, partitions them by time, and flushes them into
columnar **Apache Parquet** segments on any `object_store` backend (in-memory, local
filesystem, S3, GCS, or Azure). A queryable manifest index enables **partition-pruned**
range scans over persisted segments, all behind a **GraphQL** API with live subscriptions.

## Table of Contents

- [Highlights](#highlights)
- [Architecture](#architecture)
- [Data Flow](#data-flow)
- [Query Flow](#query-flow)
- [Crate Layout](#crate-layout)
- [Getting Started](#getting-started)
- [GraphQL API](#graphql-api)
- [Configuration](#configuration)
- [Observability](#observability)
- [Complexity](#complexity)
- [Demo Output](#demo-output)
- [Testing](#testing)
- [Docker](#docker)
- [License](#license)

## Highlights

- **Streaming ingestion** with per-`(stream, partition)` buffering and automatic
  size-triggered segment flushes.
- **Object-store native** — one `ObjectStorePort` abstracts in-memory, local, and cloud
  (S3/GCS/Azure) blob stores via the `object_store` crate.
- **Columnar Parquet segments** (Snappy-compressed) written off the async executor with
  `spawn_blocking`.
- **Partition pruning** — a `BTreeMap`-backed manifest answers range queries by scanning
  only overlapping segments (`O(log S + k)`).
- **CQRS** — a single broadcast bus is the write-side `EventSink` and the read-side
  `StreamEventStream` powering GraphQL subscriptions.
- **Resilience** — timeouts, retry-with-backoff, rate limiting, and a circuit breaker
  guard every I/O boundary.
- **Hexagonal architecture** — a pure domain core depends only on ports; adapters and the
  web framework live at the edges.
- **Compile-time safety** — newtypes (`StreamId`, `PartitionKey`, `SegmentId`) make
  invalid states unrepresentable.

## Architecture

```mermaid
flowchart TD
    Client[GraphQL Client] -->|ingest / query| API[streamforge-api schema]
    API --> Engine[StreamEngine write side]
    API --> Query[QueryService read side]
    Engine --> Ports[Domain Ports]
    Query --> Ports
    Ports --> Codec[ParquetSegmentCodec]
    Ports --> Store[ObjectStoreAdapter]
    Ports --> Manifest[MemoryManifestStore]
    Ports --> Bus[BroadcastEventBus]
    Store --> Cloud[(S3 GCS Azure Local Memory)]
    Bus -->|subscribe| Sub[GraphQL Subscriptions]
```

## Data Flow

```mermaid
flowchart LR
    Events[Raw Events] --> RateLimit[Rate Limiter]
    RateLimit --> Buffer[Per Partition Buffers]
    Buffer -->|threshold reached| Encode[Encode Parquet]
    Encode --> Put[Put To Object Store]
    Put --> Append[Append To Manifest]
    Append --> Publish[Publish SegmentFlushed]
```

## Query Flow

```mermaid
flowchart LR
    Range[Range Query] --> Prune[Prune Segments By Partition]
    Prune --> Fetch[Fetch Segment Bytes]
    Fetch --> Decode[Decode Parquet]
    Decode --> Filter[Filter By Time And Key]
    Filter --> Hits[Query Hits]
```

## Crate Layout

| Crate | Responsibility |
|---|---|
| `streamforge-types` | Newtypes, events, ranges, segment metadata (pure, no I/O). |
| `streamforge-resilience` | Timeout, retry, rate limiter, circuit breaker, clock. |
| `streamforge-core` | Ports + `StreamEngine` (write) and `QueryService` (read). |
| `streamforge-infra` | Object-store, Parquet codec, manifest, event bus, generator. |
| `streamforge-api` | `async-graphql` schema: queries, mutations, subscriptions. |
| `streamforge-node` | Composition root: CLI, HTTP server, telemetry, demo. |

Dependencies point inward (ports-and-adapters); the domain never imports a web or storage
framework.

## Getting Started

```bash
# Run the end-to-end demo (in-memory backend)
cargo run -p streamforge-node -- demo --events 5000 --devices 16 --payload-bytes 128

# Start the GraphQL server (in-memory)
cargo run -p streamforge-node -- serve --port 8080

# Start with a durable local-filesystem backend
cargo run -p streamforge-node -- serve --port 8080 --data-dir ./data
```

Open the GraphQL playground at `http://127.0.0.1:8080/graphql`.

## GraphQL API

```graphql
mutation Ingest($events: [RawEventInput!]!) {
  ingest(events: $events) { accepted segmentsFlushed }
}

mutation Flush { flush }

query Scan($in: RangeQueryInput!) {
  rangeQuery(input: $in) { stream timestamp key payloadLen segment }
}

query Stats { storeStats { segments events streams partitions bytes } }

subscription Live { streamEvents { kind count segment rows bytes reason at } }
```

## Configuration

| Flag / Env | Default | Meaning |
|---|---|---|
| `--host` / `STREAMFORGE_HOST` | `127.0.0.1` | Bind interface. |
| `--port` / `STREAMFORGE_PORT` | `8080` | HTTP port. |
| `--partition-span` / `STREAMFORGE_PARTITION_SPAN` | `60000` | Timestamp units per partition. |
| `--segment-max-rows` / `STREAMFORGE_SEGMENT_ROWS` | `1000` | Rows before an automatic flush. |
| `--event-capacity` / `STREAMFORGE_EVENT_CAPACITY` | `1024` | Broadcast channel capacity. |
| `--data-dir` / `STREAMFORGE_DATA_DIR` | _(unset)_ | Local backend directory (else in-memory). |
| `--log-json` / `STREAMFORGE_LOG_JSON` | `false` | Structured JSON logging. |

## Observability

- **Tracing** — structured spans via `tracing` + `tracing-subscriber` (compact or JSON).
- **Metrics** — Prometheus counters (`streamforge_events_accepted_total`,
  `streamforge_segments_flushed_total`, `streamforge_queries_total`, ...) exposed at
  `/metrics`.
- **Health** — `/health/live` and `/health/ready` probes.

## Complexity

| Operation | Time | Space | Notes |
|---|---|---|---|
| `ingest(batch)` | O(n) | O(n) | Buffer append; n = batch size. |
| segment flush | O(r) | O(r) | Parquet encode; r = rows in segment. |
| `segments_in_range` | O(log S + k) | O(k) | `BTreeMap` range scan; S segments, k matching. |
| `range_query` | O(log S + k*r) | O(r) | Decode k segments of r rows each. |
| rate-limit check | O(1) | O(1) | Token bucket. |

## Demo Output

```text
== StreamForge demo ==
synthesized events   : 5000
accepted             : 5000
segments flushed     : 1
-- store stats --
  segments           : 1
  events             : 5000
  streams            : 1
  partitions         : 1
  bytes              : 256638
-- sample (first 10) --
  ts=       0 key=device-015   payload=128B seg=fleet.telemetry/0/segment-000000000001.parquet
  ...
-- key filter device-000 (5) --
  ts=      60 key=device-000
  ts=     290 key=device-000
```

## Testing

All layers are covered by unit and integration tests (mockall for ports, real Parquet
round-trips for the codec, `tower::oneshot` for the HTTP surface).

| Crate | Tests |
|---|---|
| `streamforge-types` | 11 |
| `streamforge-resilience` | 13 |
| `streamforge-core` | 15 |
| `streamforge-infra` | 9 |
| `streamforge-api` | 7 |
| `streamforge-node` | 11 |
| **Total** | **66** |

<details>
<summary>Run the suite</summary>

```bash
cargo test --workspace
cargo clippy --all-targets --all-features -- -D warnings
cargo fmt --all -- --check
cargo bench -p streamforge-node   # criterion benchmarks
```

</details>

## Docker

```bash
docker compose up --build                 # StreamForge only
docker compose --profile monitoring up    # + Prometheus at :9090
```

## License

Licensed under the MIT License. See `LICENSE` for details.
