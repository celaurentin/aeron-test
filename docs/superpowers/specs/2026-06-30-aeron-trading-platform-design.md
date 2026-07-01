# Aeron Trading Platform — Learning Side Project Design

**Date:** 2026-06-30
**Goal:** Learn Aeron by building a two-process market data system in Scala that directly addresses the stateful preload problem of a Pekko-based production platform.

---

## Context & Motivation

The production platform is Pekko-based and preloads thousands of entities (instruments) into memory at startup. This causes:

- Memory pressure in production
- Slow startup preventing 24×7 availability
- Difficult on-demand deployments

This side project uses a trading/market data domain to learn how Aeron's programming model enables a fundamentally different approach: entities materialize on demand from the event stream rather than being preloaded from a database.

---

## Architecture Overview

Two JVM processes on the same machine communicate via **Aeron IPC** (shared memory-mapped files — no network stack, microsecond latency).

```
┌─────────────────────────────┐       Aeron IPC        ┌──────────────────────────────────┐
│       FeedProcess           │  aeron:ipc, streamId=1  │       PlatformProcess            │
│                             │ ──────────────────────► │                                  │
│  Generates N instruments    │                         │  Subscribes to tick stream       │
│  Publishes price ticks      │                         │  Materializes InstrumentState    │
│  at configurable rate       │                         │  on first tick (no preload)      │
└─────────────────────────────┘                         └──────────────────────────────────┘
             │                                                         │
             └──────────────── standalone MediaDriver ────────────────┘
                                  (MediaDriverProcess)
```

**MediaDriver note:** Aeron IPC requires both processes to connect to the **same** MediaDriver instance (same `aeronDir`). Two embedded drivers in two separate JVMs would conflict. The solution is a dedicated `MediaDriverProcess` — a third JVM main class that starts a standalone driver and holds it open. FeedProcess and PlatformProcess both connect to it by pointing `aeronDirectoryName` at the same directory (e.g., `/tmp/aeron`). In production, the MediaDriver would run as a system service.

### Two Phases

| Phase | Focus | New Aeron Concepts |
|---|---|---|
| 1 | Live pub/sub, lazy entity materialization | MediaDriver, Publication, Subscription, SBE, IdleStrategy |
| 2 | Replay on restart via Aeron Archive | AeronArchive, recordings, replay streams |

---

## Project Structure

```
aeron-test/
  build.sbt
  project/
    plugins.sbt          ← no SBE plugin needed; codegen via sbt sourceGenerators task
  modules/
    common/
      src/main/resources/sbe/instrument-tick.xml   ← SBE schema
      src/main/java/sbe/                           ← generated SBE codecs (sbt task output)
      src/main/scala/common/InstrumentRegistry.scala
    driver/
      src/main/scala/driver/MediaDriverProcess.scala ← standalone MediaDriver launcher
    feed/
      src/main/scala/feed/FeedProcess.scala
      src/main/scala/feed/TickGenerator.scala
      src/main/resources/application.conf
    platform/
      src/main/scala/platform/PlatformProcess.scala
      src/main/scala/platform/InstrumentState.scala
      src/main/scala/platform/MetricsPrinter.scala
      src/main/resources/application.conf
```

**SBE codegen note:** There is no published `sbt-sbe` plugin. Instead, `build.sbt` defines a custom `sourceGenerators` task in the `common` module that invokes the `SbeTool` main class (from `sbe-tool` JAR on the classpath) against `instrument-tick.xml`, writing Java sources into `target/scala-x.x/src_managed/`. This is a one-time setup that works cleanly with sbt's incremental compilation.

---

## Message Format — `InstrumentTick` (SBE)

SBE (Simple Binary Encoding) provides fixed-size, zero-copy, zero-allocation binary encoding. Schema defined in XML; codecs generated at compile time by a custom sbt `sourceGenerators` task (see Project Structure note).

### Schema Fields

| Field | SBE Type | Size | Notes |
|---|---|---|---|
| `instrumentId` | `int32` | 4 bytes | Integer key; avoids variable-length strings on the wire |
| `bidPrice` | `double` | 8 bytes | Best bid |
| `askPrice` | `double` | 8 bytes | Best ask |
| `lastPrice` | `double` | 8 bytes | Last traded price |
| `volume` | `int64` | 8 bytes | Cumulative volume for this tick |
| `timestamp` | `int64` | 8 bytes | Epoch nanoseconds |

**Total wire size: 44 bytes per tick (fixed).**

### Symbol Table

`InstrumentRegistry` holds a static `Map[Int, String]` (`1 → "AAPL"`, `2 → "MSFT"`, …) loaded from config. This is the **only** preload — a tiny symbol table, not entity state. Both processes load the same registry from a shared config file.

---

## FeedProcess

### Responsibilities

- Connect `Aeron` to the shared `MediaDriverProcess` (same `aeronDirectoryName`)
- Add a `Publication` on `aeron:ipc`, `streamId=1`
- Run a tick loop: for each instrument, generate a tick, encode with SBE, `offer()` to the publication
- Handle back-pressure explicitly via `offer()` return codes

### Key Components

| Component | Role |
|---|---|
| `Aeron.connect()` | Connects to the running standalone MediaDriver via shared dir |
| `Publication` | Write end of the channel; `offer(buffer, offset, length)` |
| `TickGenerator` | Random walk price model: `lastPrice ± smallDelta` per instrument |
| `IdleStrategy` | `BackoffIdleStrategy` — CPU-friendly when back-pressured |
| Rate limiter | Token bucket capping ticks/sec; configurable from 100 to 1 000 000/sec |

### Back-Pressure Contract

`Publication.offer()` returns negative codes instead of blocking:

| Return Code | Meaning | Action |
|---|---|---|
| `BACK_PRESSURED` | Subscriber too slow | Idle, retry |
| `NOT_CONNECTED` | No subscriber yet | Idle, retry |
| `ADMIN_ACTION` | Driver housekeeping | Retry immediately |
| `≥ 0` | Success (position) | Continue |

This makes the back-pressure contract explicit — the key difference from Pekko Streams, which handles this automatically.

### Configuration (`feed/application.conf`)

```hocon
feed {
  instruments    = 500
  ticksPerSecond = 10000
  channel        = "aeron:ipc"
  streamId       = 1
}
```

---

## PlatformProcess

### Responsibilities

- Connect `Aeron` to the shared `MediaDriverProcess`
- Add a `Subscription` on `aeron:ipc`, `streamId=1`
- Poll fragments via a `FragmentHandler` that decodes each tick and updates `stateMap`
- Print periodic metrics showing instruments materializing over time

### `InstrumentState` — The Entity

```scala
case class InstrumentState(
  instrumentId:  Int,
  symbol:        String,
  bid:           Double,
  ask:           Double,
  lastPrice:     Double,
  totalVolume:   Long,
  tickCount:     Long,
  firstSeenAt:   Long,
  lastUpdatedAt: Long
)
```

### Lazy Materialization Pattern

`stateMap: Map[Int, InstrumentState]` starts **completely empty**. On each incoming tick:

```
if stateMap.contains(instrumentId) → update existing state (fold new tick in)
else                               → create new InstrumentState (entity born here)
```

No startup loading. No warm-up phase. The process starts in milliseconds regardless of how many instruments exist. Only instruments that produce ticks consume memory.

### Fragment Handler

```scala
val handler: FragmentHandler = (buffer, offset, length, header) =>
  decoder.wrap(buffer, offset, actingBlockLength, actingVersion)
  val id = decoder.instrumentId()
  stateMap.updateWith(id) {
    case Some(s) => Some(s.applyTick(decoder))
    case None    => Some(InstrumentState.fromTick(decoder, registry))
  }
```

### Observable Metrics

`MetricsPrinter` logs every 5 seconds:

```
[t=5s]  instruments alive: 312 / 500 | ticks processed:  48,201 | avg latency: 4µs
[t=10s] instruments alive: 500 / 500 | ticks processed: 102,847 | avg latency: 3µs
```

This makes the materialization process directly observable — the key learning artifact of Phase 1.

### Configuration (`platform/application.conf`)

```hocon
platform {
  channel  = "aeron:ipc"
  streamId = 1
}
```

---

## Phase 2 — Aeron Archive

### Problem Solved

When PlatformProcess restarts after Phase 1, `stateMap` is empty and must wait for the live feed to re-deliver all instruments. Phase 2 eliminates this wait by recording the tick stream to disk and replaying on startup.

### FeedProcess Changes

FeedProcess connects an `AeronArchive` and starts a recording before publishing:

```
AeronArchive.connect()
archive.startRecording("aeron:ipc", streamId=1, SourceLocation.LOCAL)
// Publication and tick loop unchanged
```

All ticks are now persisted to the archive directory automatically. The tick loop is identical to Phase 1.

### PlatformProcess Startup Sequence

```
1. AeronArchive.connect()
2. Find latest recordingId for streamId=1
3. archive.startReplay(recordingId, fromPosition=0) → replayStreamId
4. Subscribe to replay stream
5. Drain all historical ticks into stateMap via same FragmentHandler
6. Detect end-of-recording (image goes unavailable)
7. Switch to live Subscription on streamId=1
8. Enter normal poll loop
```

State is fully rebuilt from the log before the first live tick is processed. Restart time is proportional to archive size, not the number of instruments.

### Architectural Insight

`InstrumentState` is a **pure projection** of the tick stream — a read model derived by replaying events. Aeron Archive is the durable log. The `FragmentHandler` is the reducer. The entity is never stored as a snapshot; it is always recomputed from the log. This is event sourcing without a framework.

### Archive Configuration

```hocon
archive {
  directory       = "/tmp/aeron-archive"
  controlChannel  = "aeron:ipc"
  controlStreamId = 10
  replayChannel   = "aeron:ipc"
  replayStreamId  = 11
}
```

---

## Pekko → Aeron Mapping

| Pekko (today) | Aeron equivalent (this project) |
|---|---|
| Actor preloaded with entity state from DB | `InstrumentState` projected from Archive replay |
| Pekko EventBus delivering changes in-process | `Publication` / `Subscription` over IPC |
| Pekko Streams backpressure (automatic) | Explicit `offer()` return codes + `IdleStrategy` |
| Akka Persistence journal | `AeronArchive` recording |
| Actor mailbox | Aeron ring buffer (managed by MediaDriver) |

---

## Key Aeron Concepts Covered

| Concept | Phase | Where Used |
|---|---|---|
| `MediaDriver` (standalone) | 1 | `MediaDriverProcess` |
| `Aeron` context + connect | 1 | Both processes |
| `Publication` + `offer()` | 1 | FeedProcess |
| `Subscription` + `poll()` | 1 | PlatformProcess |
| `FragmentHandler` | 1 | PlatformProcess |
| Channel URI (`aeron:ipc`) | 1 | Both processes |
| `IdleStrategy` | 1 | Both processes |
| SBE schema + codecs | 1 | `common` module |
| `AeronArchive` recording | 2 | FeedProcess |
| `AeronArchive` replay | 2 | PlatformProcess |
| End-of-recording detection | 2 | PlatformProcess |

---

## Success Criteria

### Phase 1
- FeedProcess publishes 500 instruments at ≥ 10 000 ticks/sec without errors
- PlatformProcess starts with empty `stateMap` and all 500 instruments materialize within ~10 seconds
- Metrics print confirms latency in single-digit microseconds
- No entity preloading: startup time is under 1 second regardless of instrument count

### Phase 2
- FeedProcess writes a recording to disk
- Stopping and restarting PlatformProcess rebuilds full `stateMap` from archive replay without waiting for live feed
- Restart time under 5 seconds for a 60-second recording

---

## Dependencies

```scala
// build.sbt (approximate versions)
"io.aeron"        % "aeron-client"  % "1.44.0"
"io.aeron"        % "aeron-driver"  % "1.44.0"
"io.aeron"        % "aeron-archive" % "1.44.0"   // Phase 2
"uk.co.real-logic" % "sbe-tool"     % "1.30.0"
"com.typesafe"    % "config"        % "1.4.3"
```

SBE codegen: no published sbt plugin exists. Use a custom `sourceGenerators` task in `common/build.sbt` that forks `uk.co.real-logic.sbe.SbeTool` against the schema XML and writes to `target/scala-x/src_managed/`.
