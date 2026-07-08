# aeron-test

A two-phase Scala market data system built on [Aeron](https://github.com/real-logic/aeron) IPC and [SBE](https://github.com/real-logic/simple-binary-encoding) encoding. The project demonstrates two complementary patterns for stateful, low-latency market data processing — **lazy entity materialization** (Phase 1) and **archive-based state reconstruction on restart** (Phase 2).

## Goals

- Explore Aeron IPC as a zero-copy transport for high-throughput tick data between JVM processes on the same machine
- Demonstrate lazy entity materialization: the platform holds no pre-allocated state; `InstrumentState` objects are created on the first tick received for each instrument
- Demonstrate archive-based warm restart: on Phase 2, the platform replays the full Aeron Archive recording on startup and reconstructs all instrument states in seconds — no database, no snapshot files, no waiting for the live feed to re-emit ticks
- Use SBE for fixed-size, allocation-free message encoding at 52 bytes per tick (8-byte header + 44-byte payload)
- Keep the stack minimal: Scala 2.13, sbt 1.9, Aeron 1.44, SBE 1.30, Typesafe Config — no actors, no frameworks

## Architecture

```
┌────────────────────────────┐
│      MediaDriverProcess     │   owns /tmp/aeron shared memory
│   (standalone MediaDriver)  │   must start first
└────────────┬───────────────┘
             │   aeron:ipc  streamId=1
    ┌────────┴──────────┐
    ▼                   ▼
FeedProcess        PlatformProcess
(publisher)         (subscriber)

500 instruments     stateMap starts EMPTY
10,000 ticks/sec    InstrumentState materializes on first tick
52 bytes/tick       MetricsPrinter logs every 5 seconds
```

All inter-process communication goes through Aeron shared memory at `/tmp/aeron`. No network sockets, no serialization round-trips beyond SBE encoding.

## Tech Stack

| Dependency | Version | Role |
|---|---|---|
| Scala | 2.13.14 | Language |
| sbt | 1.9.9 | Build tool |
| Aeron | 1.44.0 | IPC transport + archive |
| Agrona | (transitive) | Off-heap buffers, idle strategies |
| SBE | 1.30.0 | Binary message encoding (codegen at compile time) |
| Typesafe Config | 1.4.3 | Per-module `application.conf` |
| ScalaTest | 3.2.18 | Unit tests |

Requires **Java 17+** (Aeron 1.44 minimum).

## Project Structure

```
modules/
  common/    — SBE schema, codegen, InstrumentRegistry
  driver/    — MediaDriverProcess (standalone Aeron MediaDriver)
  feed/      — TickGenerator, RateLimiter, FeedProcess (publisher)
  platform/  — InstrumentState, MetricsPrinter, PlatformProcess (subscriber)
```

## Phase 1 — Lazy InstrumentState Materialization

**Status: complete**

### What it does

- `MediaDriverProcess` launches a standalone Aeron `MediaDriver` bound to `/tmp/aeron`. It must start before the other two processes.
- `FeedProcess` generates synthetic price ticks for 500 instruments using a random-walk price model and publishes them at 10,000 ticks/sec over `aeron:ipc` streamId=1, encoded as SBE `InstrumentTick` messages.
- `PlatformProcess` subscribes on the same channel. Its `stateMap: HashMap[Int, InstrumentState]` starts completely empty. On the first tick for a given instrument, `InstrumentState.fromTick()` creates the entity; subsequent ticks call `InstrumentState.applyTick()`, which returns an updated immutable copy accumulating `totalVolume` and `tickCount`. All 500 instruments are alive within ~10 seconds.

### Key design points

- **No pre-allocation.** The platform does not pre-create 500 empty structs. Entities only exist once data flows.
- **Immutable state updates.** `InstrumentState` is a `case class`; every tick produces a new copy via `copy(...)`. The mutable `HashMap` holds the latest version.
- **Back-pressure.** `FeedProcess` checks `publication.offer()` return codes and spin-waits with `BackoffIdleStrategy` rather than dropping ticks.
- **SBE codegen.** The SBE schema (`instrument-tick.xml`) is compiled to Java sources by the `sbe-tool` during `sbt compile` via a custom source generator task in `build.sbt`. Generated classes (`InstrumentTickEncoder`, `InstrumentTickDecoder`) are not checked in.

### Running Phase 1

Open three terminals in the project root. Start in order:

**Terminal 1 — driver (start first):**
```bash
sbt "driver/run"
# Expected: MediaDriver running. Press Ctrl+C to stop.
```

**Terminal 2 — platform:**
```bash
sbt "platform/run"
# Expected: Subscribed to channel=aeron:ipc streamId=1
#           stateMap starts EMPTY — instruments materialize on first tick received
```

**Terminal 3 — feed:**
```bash
sbt "feed/run"
# Expected: Publishing to channel=aeron:ipc streamId=1 at 10000 ticks/sec
```

Watch Terminal 2 — metrics print every 5 seconds:
```
[t=5s]   instruments alive: 312 / 500 | ticks processed:  48,201
[t=10s]  instruments alive: 500 / 500 | ticks processed: 102,847
```

All 500 instruments should be alive within ~10 seconds. Stop all three with `Ctrl+C`.

### Running the tests

```bash
sbt test
```

Covers `InstrumentRegistry` (symbol formatting, 1-based IDs), `TickGenerator` (positive prices, ask > bid, diverging instruments), and `InstrumentState` (initial creation, volume accumulation, tick counting, field preservation).

---

## Phase 2 — Archive-Based State Reconstruction on Restart

**Status: planned**

### Goal

When `PlatformProcess` restarts — after a crash, a deploy, or a scheduled shutdown — it should rebuild the full `stateMap` from the Aeron Archive instead of waiting for the live feed to re-emit ticks for all 500 instruments. This eliminates the cold-start window where the platform has incomplete state.

### What will change

- `MediaDriverProcess` is upgraded to `ArchivingMediaDriver`, which records the live `aeron:ipc` stream to `/tmp/aeron-archive/` as segment files.
- `FeedProcess` connects to `AeronArchive` on startup and calls `startRecording()` before publishing, so every tick is persisted as it flows.
- `PlatformProcess` on startup connects to the archive, finds the latest recording for streamId=1, replays it from position 0, and drives all replayed ticks through the same `FragmentHandler` used for live data. Once the replay image disconnects (end of recording), the process switches to the live subscription. All 500 `InstrumentState` objects are reconstructed in seconds without any live feed running.

### Expected Phase 2 startup sequence

```
Connecting to ArchivingMediaDriver at /tmp/aeron ...
Found recordingId=0 — replaying from position 0 ...
Replay image connected — draining history ...
Replay complete. stateMap has 500 instruments materialized.
Switched to live subscription on channel=aeron:ipc streamId=1
```

This completes in under 5 seconds for a 60-second recording, with no database, no snapshot file, and no dependency on the feed being alive.

### Phase 1 and Phase 2 coexist

Phase 2 is purely evolutionary — it modifies the same three files rather than introducing new processes or modules.

| Component | Phase 1 | Phase 2 change |
|---|---|---|
| `MediaDriverProcess` | plain `MediaDriver` | replaced by `ArchivingMediaDriver` — same shared memory, plus segment files written to `/tmp/aeron-archive/` |
| `FeedProcess` | publishes ticks | same publish loop, plus `AeronArchive.connect()` + `startRecording()` before the loop starts |
| `PlatformProcess` | subscribes live | same `FragmentHandler` + live subscription, plus a replay block that runs first on startup |
| `InstrumentState`, `InstrumentRegistry`, `TickGenerator` | unchanged | unchanged |

The live data path after startup is **identical** to Phase 1. Phase 2 only wraps it: the driver persists messages as they flow, the feed tells the archive to record before publishing, and the platform drains the archive through the same handler before switching to the live stream.

Phase 2 also degrades gracefully on first boot — if no recording exists yet, `PlatformProcess` skips replay and proceeds exactly as Phase 1 (`No archive recording found — starting from empty state`). Archive replay only activates from the second run onward.

---

## Configuration

Each module reads its own `application.conf` from the classpath. All must agree on `aeron.directory`.

| Key | Default | Module |
|---|---|---|
| `aeron.directory` | `/tmp/aeron` | driver, feed, platform |
| `feed.instruments` | `500` | feed |
| `feed.ticksPerSecond` | `10000` | feed |
| `feed.channel` | `aeron:ipc` | feed |
| `feed.streamId` | `1` | feed |
| `platform.instruments` | `500` | platform |
| `platform.channel` | `aeron:ipc` | platform |
| `platform.streamId` | `1` | platform |
| `archive.directory` | `/tmp/aeron-archive` | driver |
| `archive.controlChannel` | `aeron:ipc` | driver, feed, platform |
| `archive.controlStreamId` | `10` | driver, feed, platform |
| `archive.replayChannel` | `aeron:ipc` | platform |
| `archive.replayStreamId` | `13` | platform |

### Aeron streamId map (Phase 2)

Six `aeron:ipc` streamIds are in use across the three processes. Some are literal config
values; others are derived in Scala as `archive.controlStreamId + N` and are **not**
visible in any `.conf` file. This table is the single source of truth — before adding a
7th archive-related stream, check here first to avoid a collision:

| streamId | Purpose | Owner / file | Defined as |
|---|---|---|---|
| `1` | Live tick stream (feed publishes, platform subscribes) | `feed/application.conf`, `platform/application.conf` (`feed.streamId` / `platform.streamId`) | config literal |
| `10` | Archive control-request / local control channel | `driver/application.conf`, `feed/application.conf`, `platform/application.conf` (`archive.controlStreamId`) | config literal |
| `11` | `FeedProcess`'s `AeronArchive.Context.controlResponseStreamId` | `modules/feed/src/main/scala/feed/FeedProcess.scala` | `ctrlStream + 1` |
| `12` | `PlatformProcess`'s `AeronArchive.Context.controlResponseStreamId` | `modules/platform/src/main/scala/platform/PlatformProcess.scala` | `ctrlStream + 2` |
| `13` | `PlatformProcess`'s `archive.replayStreamId` (dedicated replay channel) | `platform/application.conf` (`archive.replayStreamId`) | config literal |
| `110` | `MediaDriverProcess`'s internal `archiveClientContext.controlResponseStreamId` (unused, exists only because disabling the archive's UDP remote control channel requires one) | `modules/driver/src/main/scala/driver/MediaDriverProcess.scala` | `ctrlStream + 100` |

Streams `11`, `12`, and `13` were spread out precisely to avoid collisions between
`FeedProcess`'s and `PlatformProcess`'s independent archive-client control-response
streams and the dedicated replay stream (see the in-code comments at each definition
site for the collision history). Any new archive-related stream should pick a value
outside `{1, 10, 11, 12, 13, 110}`.

## SBE Message Format

Schema: `modules/common/src/main/resources/sbe/instrument-tick.xml`

| Field | Type | Bytes |
|---|---|---|
| Header (blockLength, templateId, schemaId, version) | 4× uint16 | 8 |
| instrumentId | int32 | 4 |
| bidPrice | double | 8 |
| askPrice | double | 8 |
| lastPrice | double | 8 |
| volume | int64 | 8 |
| timestamp | int64 | 8 |
| **Total** | | **52** |

`instrumentId` is always 1-based (never 0). Generated encoder/decoder classes live in the `sbe` package and are produced at compile time — never checked in.
