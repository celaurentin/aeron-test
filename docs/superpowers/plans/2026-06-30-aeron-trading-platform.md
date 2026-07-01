# Aeron Trading Platform Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a two-process Scala market data system using Aeron IPC that demonstrates lazy entity materialization (Phase 1) and archive-based state replay on restart (Phase 2).

**Architecture:** A standalone `MediaDriverProcess` brokers shared memory between `FeedProcess` (SBE-encoded tick publisher) and `PlatformProcess` (lazy subscriber that materializes `InstrumentState` on first tick received). Phase 2 upgrades the driver to an `ArchivingMediaDriver` so PlatformProcess can replay the full tick history on restart without waiting for the live feed.

**Tech Stack:** Scala 2.13, sbt 1.9, Aeron 1.44.0, Agrona (transitive), SBE 1.30.0, Typesafe Config 1.4.3, ScalaTest 3.2.18

## Global Constraints

- Java 17+ required (Aeron 1.44 minimum)
- All processes share `aeronDirectoryName = /tmp/aeron` — must match across all configs
- No Pekko, no actors, no frameworks beyond Aeron + Scala stdlib + Typesafe Config
- Scala 2.13.14, sbt 1.9.9, Aeron 1.44.0, SBE 1.30.0
- `instrumentId` is 1-based (`1` to `N`), never 0
- Phase 2 modifies `MediaDriverProcess` and `PlatformProcess`; `FeedProcess` gains one archive block; no other files change

---

## File Map

```
modules/common/src/main/resources/sbe/instrument-tick.xml     Task 2
modules/common/src/main/scala/common/InstrumentRegistry.scala Task 3
modules/common/src/test/scala/common/InstrumentRegistrySpec.scala Task 3

modules/driver/src/main/scala/driver/MediaDriverProcess.scala Task 4  (modified Task 9)
modules/driver/src/main/resources/application.conf            Task 4  (modified Task 9)

modules/feed/src/main/scala/feed/TickGenerator.scala          Task 5
modules/feed/src/test/scala/feed/TickGeneratorSpec.scala      Task 5
modules/feed/src/main/scala/feed/RateLimiter.scala            Task 6
modules/feed/src/main/scala/feed/FeedProcess.scala            Task 6  (modified Task 9)
modules/feed/src/main/resources/application.conf              Task 6

modules/platform/src/main/scala/platform/InstrumentState.scala    Task 7
modules/platform/src/test/scala/platform/InstrumentStateSpec.scala Task 7
modules/platform/src/main/scala/platform/MetricsPrinter.scala     Task 8
modules/platform/src/main/scala/platform/PlatformProcess.scala    Task 8  (modified Task 10)
modules/platform/src/main/resources/application.conf              Task 8
```

---

### Task 1: sbt multi-module scaffold

**Files:**
- Create: `build.sbt`
- Create: `project/build.properties`
- Create: `project/plugins.sbt`

**Interfaces:**
- Produces: compilable sbt project with four modules — `common`, `driver`, `feed`, `platform`

- [ ] **Step 1: Create `project/build.properties`**

```
sbt.version=1.9.9
```

- [ ] **Step 2: Create `project/plugins.sbt`**

```scala
// empty — no plugins needed; SBE codegen uses a custom task in build.sbt
```

- [ ] **Step 3: Create `build.sbt`**

```scala
val aeronVersion     = "1.44.0"
val sbeVersion       = "1.30.0"
val configVersion    = "1.4.3"
val scalatestVersion = "3.2.18"
val scala213         = "2.13.14"

// Separate ivy config for SBE tool — not included in runtime classpath
val SbeGen = config("sbegen").hide

lazy val root = (project in file("."))
  .aggregate(common, driver, feed, platform)
  .settings(
    name         := "aeron-test",
    scalaVersion := scala213,
    publish / skip := true
  )

lazy val common = (project in file("modules/common"))
  .configs(SbeGen)
  .settings(
    name         := "common",
    scalaVersion := scala213,
    ivyConfigurations += SbeGen,
    libraryDependencies ++= Seq(
      "io.aeron"          % "aeron-client" % aeronVersion,
      "com.typesafe"      % "config"       % configVersion,
      "org.scalatest"    %% "scalatest"    % scalatestVersion % Test,
      "uk.co.real-logic"  % "sbe-tool"     % sbeVersion       % SbeGen
    ),
    Compile / sourceGenerators += Def.task {
      val schema = (Compile / resourceDirectory).value / "sbe" / "instrument-tick.xml"
      val outDir = (Compile / sourceManaged).value / "sbe"
      IO.createDirectory(outDir)
      val cp = Classpaths.managedJars(SbeGen, Set("jar"), update.value).files
      val jvmArgs = List(
        s"-Dsbe.output.dir=${outDir.absolutePath}",
        "-Dsbe.target.language=Java"
      )
      Fork.java(
        ForkOptions(),
        jvmArgs ::: List(
          "-cp", cp.mkString(java.io.File.pathSeparator),
          "uk.co.real_logic.sbe.SbeTool",
          schema.absolutePath
        )
      )
      (outDir ** "*.java").get
    }.taskValue
  )

lazy val driver = (project in file("modules/driver"))
  .dependsOn(common)
  .settings(
    name         := "driver",
    scalaVersion := scala213,
    libraryDependencies ++= Seq(
      "io.aeron" % "aeron-driver"  % aeronVersion,
      "io.aeron" % "aeron-archive" % aeronVersion
    )
  )

lazy val feed = (project in file("modules/feed"))
  .dependsOn(common)
  .settings(
    name         := "feed",
    scalaVersion := scala213,
    libraryDependencies ++= Seq(
      "io.aeron"      % "aeron-client"  % aeronVersion,
      "io.aeron"      % "aeron-archive" % aeronVersion,
      "com.typesafe"  % "config"        % configVersion,
      "org.scalatest" %% "scalatest"    % scalatestVersion % Test
    )
  )

lazy val platform = (project in file("modules/platform"))
  .dependsOn(common)
  .settings(
    name         := "platform",
    scalaVersion := scala213,
    libraryDependencies ++= Seq(
      "io.aeron"      % "aeron-client"  % aeronVersion,
      "io.aeron"      % "aeron-archive" % aeronVersion,
      "com.typesafe"  % "config"        % configVersion,
      "org.scalatest" %% "scalatest"    % scalatestVersion % Test
    )
  )
```

- [ ] **Step 4: Create module directory skeletons**

```bash
mkdir -p modules/common/src/{main/{scala/common,resources/sbe},test/scala/common}
mkdir -p modules/driver/src/main/{scala/driver,resources}
mkdir -p modules/feed/src/{main/{scala/feed,resources},test/scala/feed}
mkdir -p modules/platform/src/{main/{scala/platform,resources},test/scala/platform}
```

- [ ] **Step 5: Verify scaffold compiles**

Run: `sbt compile`
Expected: `[success]` — no sources yet, but dependency resolution must complete cleanly

- [ ] **Step 6: Commit**

```bash
git add build.sbt project/
git commit -m "feat: sbt multi-module scaffold for aeron-test"
```

---

### Task 2: SBE schema + codegen verification

**Files:**
- Create: `modules/common/src/main/resources/sbe/instrument-tick.xml`

**Interfaces:**
- Produces: `sbe.InstrumentTickEncoder`, `sbe.InstrumentTickDecoder`, `sbe.MessageHeaderEncoder`, `sbe.MessageHeaderDecoder` (Java classes, generated at compile time)
- Key constants: `InstrumentTickEncoder.BLOCK_LENGTH` (44), `InstrumentTickEncoder.TEMPLATE_ID` (1), `InstrumentTickEncoder.SCHEMA_ID` (1), `InstrumentTickEncoder.SCHEMA_VERSION` (0), `MessageHeaderEncoder.ENCODED_LENGTH` (8)

- [ ] **Step 1: Write the SBE schema**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<sbe:messageSchema xmlns:sbe="http://fixprotocol.io/2016/sbe"
                   package="sbe"
                   id="1"
                   version="0"
                   semanticVersion="5.2"
                   description="Aeron Trading Platform">

    <types>
        <composite name="messageHeader"
                   description="Message identifiers and length of message root">
            <type name="blockLength" primitiveType="uint16"/>
            <type name="templateId"  primitiveType="uint16"/>
            <type name="schemaId"    primitiveType="uint16"/>
            <type name="version"     primitiveType="uint16"/>
        </composite>
    </types>

    <sbe:message name="InstrumentTick" id="1"
                 description="Price tick for an instrument">
        <field name="instrumentId" id="1" type="int32"/>
        <field name="bidPrice"     id="2" type="double"/>
        <field name="askPrice"     id="3" type="double"/>
        <field name="lastPrice"    id="4" type="double"/>
        <field name="volume"       id="5" type="int64"/>
        <field name="timestamp"    id="6" type="int64"/>
    </sbe:message>

</sbe:messageSchema>
```

- [ ] **Step 2: Trigger codegen and verify**

Run: `sbt "common/compile"`
Expected: console shows SBE generating files, then `[success]`. Verify generated files exist:

```bash
find modules/common/target -name "*.java" | grep -i tick
```

Expected output (paths contain `src_managed`):
```
modules/common/target/scala-2.13/src_managed/main/sbe/InstrumentTickEncoder.java
modules/common/target/scala-2.13/src_managed/main/sbe/InstrumentTickDecoder.java
modules/common/target/scala-2.13/src_managed/main/sbe/MessageHeaderEncoder.java
modules/common/target/scala-2.13/src_managed/main/sbe/MessageHeaderDecoder.java
```

- [ ] **Step 3: Confirm BLOCK_LENGTH = 44**

```bash
grep "BLOCK_LENGTH" modules/common/target/scala-2.13/src_managed/main/sbe/InstrumentTickEncoder.java
```

Expected: `public static final int BLOCK_LENGTH = 44;`

- [ ] **Step 4: Commit**

```bash
git add modules/common/src/main/resources/sbe/instrument-tick.xml
git commit -m "feat: SBE schema for InstrumentTick (44 bytes per tick)"
```

---

### Task 3: InstrumentRegistry

**Files:**
- Create: `modules/common/src/main/scala/common/InstrumentRegistry.scala`
- Create: `modules/common/src/test/scala/common/InstrumentRegistrySpec.scala`

**Interfaces:**
- Produces: `InstrumentRegistry.generate(count: Int): Map[Int, String]`
  - Keys are 1-based integers `1..count`
  - Values are `f"INST_${id}%04d"` (e.g., `1 → "INST_0001"`, `500 → "INST_0500"`)

- [ ] **Step 1: Write the failing test**

File: `modules/common/src/test/scala/common/InstrumentRegistrySpec.scala`

```scala
package common

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class InstrumentRegistrySpec extends AnyFlatSpec with Matchers {

  "InstrumentRegistry.generate" should "produce the correct number of entries" in {
    InstrumentRegistry.generate(10) should have size 10
  }

  it should "use 1-based instrument IDs" in {
    val reg = InstrumentRegistry.generate(5)
    reg.keys should contain allOf (1, 2, 3, 4, 5)
    reg should not contain key(0)
  }

  it should "format symbols as INST_XXXX" in {
    val reg = InstrumentRegistry.generate(3)
    reg(1) shouldBe "INST_0001"
    reg(2) shouldBe "INST_0002"
    reg(3) shouldBe "INST_0003"
  }

  it should "format four-digit-padded symbols for IDs above 9" in {
    val reg = InstrumentRegistry.generate(500)
    reg(9)   shouldBe "INST_0009"
    reg(10)  shouldBe "INST_0010"
    reg(100) shouldBe "INST_0100"
    reg(500) shouldBe "INST_0500"
  }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `sbt "common/testOnly common.InstrumentRegistrySpec"`
Expected: FAIL with `object InstrumentRegistry is not a member of package common`

- [ ] **Step 3: Write the implementation**

File: `modules/common/src/main/scala/common/InstrumentRegistry.scala`

```scala
package common

object InstrumentRegistry {
  def generate(count: Int): Map[Int, String] =
    (1 to count).map(id => id -> f"INST_$id%04d").toMap
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `sbt "common/testOnly common.InstrumentRegistrySpec"`
Expected: `All tests passed`

- [ ] **Step 5: Commit**

```bash
git add modules/common/src/
git commit -m "feat: InstrumentRegistry generates 1-based Int->Symbol map"
```

---

### Task 4: MediaDriverProcess (Phase 1)

**Files:**
- Create: `modules/driver/src/main/scala/driver/MediaDriverProcess.scala`
- Create: `modules/driver/src/main/resources/application.conf`

**Interfaces:**
- Produces: a runnable process that holds an Aeron MediaDriver open at `/tmp/aeron`
- Consumes: `aeron.directory` from config

- [ ] **Step 1: Write `application.conf`**

File: `modules/driver/src/main/resources/application.conf`

```hocon
aeron.directory = "/tmp/aeron"
```

- [ ] **Step 2: Write `MediaDriverProcess`**

File: `modules/driver/src/main/scala/driver/MediaDriverProcess.scala`

```scala
package driver

import com.typesafe.config.ConfigFactory
import io.aeron.driver.MediaDriver

object MediaDriverProcess extends App {
  val config   = ConfigFactory.load()
  val aeronDir = config.getString("aeron.directory")

  val ctx = new MediaDriver.Context()
    .aeronDirectoryName(aeronDir)
    .dirDeleteOnStart(true)
    .dirDeleteOnShutdown(true)

  println(s"Starting standalone MediaDriver at $aeronDir ...")
  val driver = MediaDriver.launch(ctx)
  println("MediaDriver running. Press Ctrl+C to stop.")

  sys.addShutdownHook {
    println("Shutting down MediaDriver ...")
    driver.close()
  }

  Thread.currentThread().join()
}
```

- [ ] **Step 3: Verify it compiles**

Run: `sbt "driver/compile"`
Expected: `[success]`

- [ ] **Step 4: Smoke-test: start and stop**

Run in a terminal:
```bash
sbt "driver/run"
```
Expected output:
```
Starting standalone MediaDriver at /tmp/aeron ...
MediaDriver running. Press Ctrl+C to stop.
```
Verify `/tmp/aeron` directory was created:
```bash
ls /tmp/aeron/
```
Press `Ctrl+C`. Expected: `Shutting down MediaDriver ...` then exit. `/tmp/aeron` is removed (dirDeleteOnShutdown).

- [ ] **Step 5: Commit**

```bash
git add modules/driver/
git commit -m "feat: standalone MediaDriverProcess for shared Aeron IPC"
```

---

### Task 5: TickGenerator

**Files:**
- Create: `modules/feed/src/main/scala/feed/TickGenerator.scala`
- Create: `modules/feed/src/test/scala/feed/TickGeneratorSpec.scala`

**Interfaces:**
- Produces: `new TickGenerator(instrumentCount: Int, seed: Long = System.nanoTime())`
- Produces: `generator.nextTick(instrumentId: Int): (Double, Double, Double, Long)` → `(bid, ask, lastPrice, volume)`
  - `instrumentId` is 1-based
  - `ask > bid` always
  - all values > 0

- [ ] **Step 1: Write the failing test**

File: `modules/feed/src/test/scala/feed/TickGeneratorSpec.scala`

```scala
package feed

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TickGeneratorSpec extends AnyFlatSpec with Matchers {

  "TickGenerator" should "produce positive bid, ask, lastPrice, and volume" in {
    val gen = new TickGenerator(instrumentCount = 5, seed = 42L)
    for (_ <- 1 to 500; id <- 1 to 5) {
      val (bid, ask, last, volume) = gen.nextTick(id)
      bid    should be > 0.0
      ask    should be > bid
      last   should be > 0.0
      volume should be > 0L
    }
  }

  it should "produce different prices for different instruments" in {
    val gen = new TickGenerator(instrumentCount = 3, seed = 42L)
    val (_, _, last1, _) = gen.nextTick(1)
    val (_, _, last2, _) = gen.nextTick(2)
    last1 should not equal last2
  }

  it should "produce different prices on successive calls for the same instrument" in {
    val gen = new TickGenerator(instrumentCount = 1, seed = 42L)
    val prices = (1 to 100).map(_ => gen.nextTick(1)._3)
    prices.distinct.size should be > 1
  }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `sbt "feed/testOnly feed.TickGeneratorSpec"`
Expected: FAIL with `not found: type TickGenerator`

- [ ] **Step 3: Write the implementation**

File: `modules/feed/src/main/scala/feed/TickGenerator.scala`

```scala
package feed

class TickGenerator(instrumentCount: Int, seed: Long = System.nanoTime()) {
  private val rng    = new java.util.Random(seed)
  // Initial price per instrument: uniform random in [10, 1000]
  private val prices = Array.tabulate(instrumentCount)(_ => 10.0 + rng.nextDouble() * 990.0)

  def nextTick(instrumentId: Int): (Double, Double, Double, Long) = {
    val idx    = instrumentId - 1  // convert 1-based to 0-based
    val delta  = rng.nextGaussian() * 0.005 * prices(idx)  // 0.5% std dev
    prices(idx) = math.max(0.01, prices(idx) + delta)
    val last   = prices(idx)
    val spread = last * 0.001  // 0.1% bid-ask spread
    val bid    = last - spread / 2.0
    val ask    = last + spread / 2.0
    val volume = rng.nextInt(1000).toLong + 1L
    (bid, ask, last, volume)
  }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `sbt "feed/testOnly feed.TickGeneratorSpec"`
Expected: `All tests passed`

- [ ] **Step 5: Commit**

```bash
git add modules/feed/src/
git commit -m "feat: TickGenerator with random-walk price model"
```

---

### Task 6: FeedProcess (Phase 1)

**Files:**
- Create: `modules/feed/src/main/scala/feed/RateLimiter.scala`
- Create: `modules/feed/src/main/scala/feed/FeedProcess.scala`
- Create: `modules/feed/src/main/resources/application.conf`

**Interfaces:**
- Consumes: `TickGenerator.nextTick(id)`, `sbe.InstrumentTickEncoder`, `sbe.MessageHeaderEncoder`
- Consumes: config keys `aeron.directory`, `feed.instruments`, `feed.ticksPerSecond`, `feed.channel`, `feed.streamId`
- Produces: SBE-encoded `InstrumentTick` messages on `aeron:ipc` streamId=1

- [ ] **Step 1: Write `application.conf`**

File: `modules/feed/src/main/resources/application.conf`

```hocon
aeron.directory = "/tmp/aeron"

feed {
  instruments    = 500
  ticksPerSecond = 10000
  channel        = "aeron:ipc"
  streamId       = 1
}
```

- [ ] **Step 2: Write `RateLimiter`**

File: `modules/feed/src/main/scala/feed/RateLimiter.scala`

```scala
package feed

class RateLimiter(targetRatePerSec: Int) {
  private val intervalNanos =
    if (targetRatePerSec <= 0) 0L
    else 1_000_000_000L / targetRatePerSec
  private var nextTickNanos = System.nanoTime()

  def await(): Unit =
    if (intervalNanos > 0) {
      while (System.nanoTime() < nextTickNanos) Thread.onSpinWait()
      nextTickNanos += intervalNanos
    }
}
```

- [ ] **Step 3: Write `FeedProcess`**

File: `modules/feed/src/main/scala/feed/FeedProcess.scala`

```scala
package feed

import com.typesafe.config.ConfigFactory
import io.aeron.{Aeron, Publication}
import org.agrona.concurrent.{BackoffIdleStrategy, UnsafeBuffer}
import sbe.{InstrumentTickEncoder, MessageHeaderEncoder}

object FeedProcess extends App {
  val config     = ConfigFactory.load()
  val aeronDir   = config.getString("aeron.directory")
  val feedCfg    = config.getConfig("feed")
  val count      = feedCfg.getInt("instruments")
  val rate       = feedCfg.getInt("ticksPerSecond")
  val channel    = feedCfg.getString("channel")
  val streamId   = feedCfg.getInt("streamId")

  val headerEncoder = new MessageHeaderEncoder()
  val tickEncoder   = new InstrumentTickEncoder()
  val buffer        = new UnsafeBuffer(java.nio.ByteBuffer.allocateDirect(512))
  val msgLength     = MessageHeaderEncoder.ENCODED_LENGTH + InstrumentTickEncoder.BLOCK_LENGTH

  val generator    = new TickGenerator(count)
  val rateLimiter  = new RateLimiter(rate)
  val idleStrategy = new BackoffIdleStrategy(100, 10, 1L, 1_000_000L)

  var running = true
  sys.addShutdownHook { running = false }

  println(s"Connecting to MediaDriver at $aeronDir ...")
  val aeron       = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir))
  val publication = aeron.addPublication(channel, streamId)

  println(s"Publishing to channel=$channel streamId=$streamId at $rate ticks/sec")
  println(s"Instruments: $count   Message size: $msgLength bytes")

  var totalTicks = 0L

  while (running) {
    var id = 1
    while (id <= count && running) {
      rateLimiter.await()

      val (bid, ask, last, vol) = generator.nextTick(id)

      headerEncoder.wrap(buffer, 0)
        .blockLength(InstrumentTickEncoder.BLOCK_LENGTH)
        .templateId(InstrumentTickEncoder.TEMPLATE_ID)
        .schemaId(InstrumentTickEncoder.SCHEMA_ID)
        .version(InstrumentTickEncoder.SCHEMA_VERSION)

      tickEncoder.wrap(buffer, MessageHeaderEncoder.ENCODED_LENGTH)
        .instrumentId(id)
        .bidPrice(bid)
        .askPrice(ask)
        .lastPrice(last)
        .volume(vol)
        .timestamp(System.nanoTime())

      var result = publication.offer(buffer, 0, msgLength)
      while (result < 0L && running) {
        if (result == Publication.CLOSED)
          throw new IllegalStateException(s"Publication closed unexpectedly")
        idleStrategy.idle()
        result = publication.offer(buffer, 0, msgLength)
      }
      idleStrategy.reset()
      totalTicks += 1
      id += 1
    }
  }

  println(s"Shutting down. Published $totalTicks ticks total.")
  publication.close()
  aeron.close()
}
```

- [ ] **Step 4: Verify it compiles**

Run: `sbt "feed/compile"`
Expected: `[success]`

- [ ] **Step 5: Commit**

```bash
git add modules/feed/src/
git commit -m "feat: FeedProcess publishes SBE-encoded ticks over Aeron IPC"
```

---

### Task 7: InstrumentState

**Files:**
- Create: `modules/platform/src/main/scala/platform/InstrumentState.scala`
- Create: `modules/platform/src/test/scala/platform/InstrumentStateSpec.scala`

**Interfaces:**
- Produces: `case class InstrumentState(instrumentId, symbol, bid, ask, lastPrice, totalVolume, tickCount, firstSeenAt, lastUpdatedAt)`
- Produces: `InstrumentState.from(instrumentId, symbol, bid, ask, lastPrice, volume, timestamp)` — creates initial state (tickCount=1)
- Produces: `InstrumentState.fromTick(decoder, registry)` — delegates to `from` using decoder values
- Produces: `state.applyValues(bid, ask, lastPrice, volume, timestamp)` — returns updated copy (accumulates volume, increments tickCount)
- Produces: `state.applyTick(decoder)` — delegates to `applyValues`

- [ ] **Step 1: Write the failing test**

File: `modules/platform/src/test/scala/platform/InstrumentStateSpec.scala`

```scala
package platform

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class InstrumentStateSpec extends AnyFlatSpec with Matchers {

  "InstrumentState.from" should "create state with correct initial values" in {
    val s = InstrumentState.from(
      instrumentId = 1, symbol = "AAPL",
      bid = 149.50, ask = 149.51, lastPrice = 149.505,
      volume = 100L, timestamp = 1000L
    )
    s.instrumentId   shouldBe 1
    s.symbol         shouldBe "AAPL"
    s.bid            shouldBe 149.50
    s.ask            shouldBe 149.51
    s.lastPrice      shouldBe 149.505
    s.totalVolume    shouldBe 100L
    s.tickCount      shouldBe 1L
    s.firstSeenAt    shouldBe 1000L
    s.lastUpdatedAt  shouldBe 1000L
  }

  "InstrumentState.applyValues" should "accumulate volume and increment tickCount" in {
    val initial = InstrumentState.from(
      instrumentId = 1, symbol = "AAPL",
      bid = 149.50, ask = 149.51, lastPrice = 149.505,
      volume = 100L, timestamp = 1000L
    )
    val updated = initial.applyValues(
      bid = 149.60, ask = 149.61, lastPrice = 149.605,
      volume = 50L, timestamp = 2000L
    )
    updated.bid          shouldBe 149.60
    updated.ask          shouldBe 149.61
    updated.lastPrice    shouldBe 149.605
    updated.totalVolume  shouldBe 150L
    updated.tickCount    shouldBe 2L
    updated.firstSeenAt  shouldBe 1000L
    updated.lastUpdatedAt shouldBe 2000L
  }

  it should "preserve instrumentId and symbol across ticks" in {
    val s0 = InstrumentState.from(1, "AAPL", 100.0, 100.1, 100.05, 10L, 0L)
    val s1 = s0.applyValues(101.0, 101.1, 101.05, 20L, 1L)
    s1.instrumentId shouldBe 1
    s1.symbol       shouldBe "AAPL"
  }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `sbt "platform/testOnly platform.InstrumentStateSpec"`
Expected: FAIL with `not found: value InstrumentState`

- [ ] **Step 3: Write the implementation**

File: `modules/platform/src/main/scala/platform/InstrumentState.scala`

```scala
package platform

import sbe.InstrumentTickDecoder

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
) {
  def applyValues(bid: Double, ask: Double, lastPrice: Double,
                  volume: Long, timestamp: Long): InstrumentState =
    copy(
      bid           = bid,
      ask           = ask,
      lastPrice     = lastPrice,
      totalVolume   = totalVolume + volume,
      tickCount     = tickCount + 1L,
      lastUpdatedAt = timestamp
    )

  def applyTick(decoder: InstrumentTickDecoder): InstrumentState =
    applyValues(
      bid       = decoder.bidPrice(),
      ask       = decoder.askPrice(),
      lastPrice = decoder.lastPrice(),
      volume    = decoder.volume(),
      timestamp = decoder.timestamp()
    )
}

object InstrumentState {
  def from(instrumentId: Int, symbol: String, bid: Double, ask: Double,
           lastPrice: Double, volume: Long, timestamp: Long): InstrumentState =
    InstrumentState(
      instrumentId  = instrumentId,
      symbol        = symbol,
      bid           = bid,
      ask           = ask,
      lastPrice     = lastPrice,
      totalVolume   = volume,
      tickCount     = 1L,
      firstSeenAt   = timestamp,
      lastUpdatedAt = timestamp
    )

  def fromTick(decoder: InstrumentTickDecoder, registry: Map[Int, String]): InstrumentState = {
    val id = decoder.instrumentId()
    from(
      instrumentId = id,
      symbol       = registry.getOrElse(id, s"UNKNOWN_$id"),
      bid          = decoder.bidPrice(),
      ask          = decoder.askPrice(),
      lastPrice    = decoder.lastPrice(),
      volume       = decoder.volume(),
      timestamp    = decoder.timestamp()
    )
  }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `sbt "platform/testOnly platform.InstrumentStateSpec"`
Expected: `All tests passed`

- [ ] **Step 5: Commit**

```bash
git add modules/platform/src/
git commit -m "feat: InstrumentState entity with lazy materialization helpers"
```

---

### Task 8: PlatformProcess (Phase 1)

**Files:**
- Create: `modules/platform/src/main/scala/platform/MetricsPrinter.scala`
- Create: `modules/platform/src/main/scala/platform/PlatformProcess.scala`
- Create: `modules/platform/src/main/resources/application.conf`

**Interfaces:**
- Consumes: `InstrumentState.fromTick`, `InstrumentState.applyTick`, `InstrumentRegistry.generate`
- Consumes: config keys `aeron.directory`, `platform.instruments`, `platform.channel`, `platform.streamId`
- Consumes: `sbe.InstrumentTickDecoder`, `sbe.MessageHeaderDecoder`

- [ ] **Step 1: Write `application.conf`**

File: `modules/platform/src/main/resources/application.conf`

```hocon
aeron.directory = "/tmp/aeron"

platform {
  instruments = 500
  channel     = "aeron:ipc"
  streamId    = 1
}
```

- [ ] **Step 2: Write `MetricsPrinter`**

File: `modules/platform/src/main/scala/platform/MetricsPrinter.scala`

```scala
package platform

class MetricsPrinter(totalInstruments: Int) {
  var ticksProcessed: Long = 0L
  var instrumentsAlive: Int = 0
  private val startMs    = System.currentTimeMillis()
  private var lastPrintMs = startMs

  def maybePrint(): Unit = {
    val now = System.currentTimeMillis()
    if (now - lastPrintMs >= 5000L) {
      val elapsedSec = (now - startMs) / 1000
      println(
        f"[t=${elapsedSec}s]  instruments alive: $instrumentsAlive%d / $totalInstruments" +
        f" | ticks processed: $ticksProcessed%,d"
      )
      lastPrintMs = now
    }
  }
}
```

- [ ] **Step 3: Write `PlatformProcess`**

File: `modules/platform/src/main/scala/platform/PlatformProcess.scala`

```scala
package platform

import com.typesafe.config.ConfigFactory
import io.aeron.Aeron
import io.aeron.logbuffer.{FragmentHandler, Header}
import org.agrona.DirectBuffer
import org.agrona.concurrent.BackoffIdleStrategy
import sbe.{InstrumentTickDecoder, MessageHeaderDecoder}
import common.InstrumentRegistry
import scala.collection.mutable

object PlatformProcess extends App {
  val config      = ConfigFactory.load()
  val aeronDir    = config.getString("aeron.directory")
  val platformCfg = config.getConfig("platform")
  val count       = platformCfg.getInt("instruments")
  val channel     = platformCfg.getString("channel")
  val streamId    = platformCfg.getInt("streamId")

  val registry      = InstrumentRegistry.generate(count)
  val stateMap      = mutable.HashMap.empty[Int, InstrumentState]
  val metrics       = new MetricsPrinter(count)
  val headerDecoder = new MessageHeaderDecoder()
  val tickDecoder   = new InstrumentTickDecoder()
  val idleStrategy  = new BackoffIdleStrategy(100, 10, 1L, 1_000_000L)

  val handler: FragmentHandler = (buffer: DirectBuffer, offset: Int, _: Int, _: Header) => {
    headerDecoder.wrap(buffer, offset, MessageHeaderDecoder.ENCODED_LENGTH, 0)
    tickDecoder.wrap(
      buffer,
      offset + MessageHeaderDecoder.ENCODED_LENGTH,
      headerDecoder.blockLength(),
      headerDecoder.version()
    )
    val id = tickDecoder.instrumentId()
    stateMap.get(id) match {
      case Some(existing) =>
        stateMap.update(id, existing.applyTick(tickDecoder))
      case None =>
        stateMap.update(id, InstrumentState.fromTick(tickDecoder, registry))
    }
    metrics.ticksProcessed += 1
    metrics.instrumentsAlive = stateMap.size
  }

  var running = true
  sys.addShutdownHook { running = false }

  println(s"Connecting to MediaDriver at $aeronDir ...")
  val aeron        = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir))
  val subscription = aeron.addSubscription(channel, streamId)

  println(s"Subscribed to channel=$channel streamId=$streamId")
  println("stateMap starts EMPTY — instruments materialize on first tick received")

  while (running) {
    val count = subscription.poll(handler, 256)
    idleStrategy.idle(count)
    metrics.maybePrint()
  }

  subscription.close()
  aeron.close()
}
```

- [ ] **Step 4: Verify it compiles**

Run: `sbt "platform/compile"`
Expected: `[success]`

- [ ] **Step 5: Integration test — run all three processes**

Open three terminals in the project root:

**Terminal 1 (start first):**
```bash
sbt "driver/run"
```
Wait for: `MediaDriver running. Press Ctrl+C to stop.`

**Terminal 2 (start second):**
```bash
sbt "platform/run"
```
Wait for: `Subscribed to channel=aeron:ipc streamId=1`

**Terminal 3 (start third):**
```bash
sbt "feed/run"
```
Wait for: `Publishing to channel=aeron:ipc streamId=1 at 10000 ticks/sec`

**Observe Terminal 2 output every 5 seconds:**
```
[t=5s]   instruments alive: 312 / 500 | ticks processed:  48,201
[t=10s]  instruments alive: 500 / 500 | ticks processed: 102,847
```

Success criteria:
- `instruments alive` reaches `500 / 500` within 15 seconds
- `ticks processed` grows steadily
- No exceptions in any terminal

Stop all three with `Ctrl+C`.

- [ ] **Step 6: Commit**

```bash
git add modules/platform/src/
git commit -m "feat: PlatformProcess with lazy InstrumentState materialization (Phase 1 complete)"
```

---

### Task 9: FeedProcess + MediaDriverProcess — add Aeron Archive recording (Phase 2)

**Files:**
- Modify: `modules/driver/src/main/scala/driver/MediaDriverProcess.scala`
- Modify: `modules/driver/src/main/resources/application.conf`
- Modify: `modules/feed/src/main/scala/feed/FeedProcess.scala`
- Modify: `modules/feed/src/main/resources/application.conf`

**Interfaces:**
- Produces: archive recordings written to `/tmp/aeron-archive/` while FeedProcess runs
- Produces: `AeronArchive` connected to `ArchivingMediaDriver` on `aeron:ipc` streamId=10

- [ ] **Step 1: Update `driver/application.conf`**

File: `modules/driver/src/main/resources/application.conf`

```hocon
aeron.directory = "/tmp/aeron"

archive {
  directory       = "/tmp/aeron-archive"
  controlChannel  = "aeron:ipc"
  controlStreamId = 10
}
```

- [ ] **Step 2: Replace `MediaDriverProcess` with `ArchivingMediaDriver`**

File: `modules/driver/src/main/scala/driver/MediaDriverProcess.scala`

```scala
package driver

import com.typesafe.config.ConfigFactory
import io.aeron.archive.{Archive, ArchivingMediaDriver}
import io.aeron.driver.MediaDriver

object MediaDriverProcess extends App {
  val config     = ConfigFactory.load()
  val aeronDir   = config.getString("aeron.directory")
  val archiveCfg = config.getConfig("archive")
  val archiveDir = archiveCfg.getString("directory")
  val ctrlChan   = archiveCfg.getString("controlChannel")
  val ctrlStream = archiveCfg.getInt("controlStreamId")

  val driverCtx = new MediaDriver.Context()
    .aeronDirectoryName(aeronDir)
    .dirDeleteOnStart(true)
    .dirDeleteOnShutdown(true)

  val archiveCtx = new Archive.Context()
    .aeronDirectoryName(aeronDir)
    .archiveDirectoryName(archiveDir)
    .controlChannel(ctrlChan)
    .controlStreamId(ctrlStream)
    .deleteArchiveOnStart(true)

  println(s"Starting ArchivingMediaDriver at $aeronDir (archive: $archiveDir) ...")
  val archivingDriver = ArchivingMediaDriver.launch(driverCtx, archiveCtx)
  println("ArchivingMediaDriver running. Press Ctrl+C to stop.")

  sys.addShutdownHook {
    println("Shutting down ArchivingMediaDriver ...")
    archivingDriver.close()
  }

  Thread.currentThread().join()
}
```

- [ ] **Step 3: Update `feed/application.conf`**

File: `modules/feed/src/main/resources/application.conf`

```hocon
aeron.directory = "/tmp/aeron"

feed {
  instruments    = 500
  ticksPerSecond = 10000
  channel        = "aeron:ipc"
  streamId       = 1
}

archive {
  controlChannel  = "aeron:ipc"
  controlStreamId = 10
}
```

- [ ] **Step 4: Add archive recording block to `FeedProcess`**

Open `modules/feed/src/main/scala/feed/FeedProcess.scala`. Add the archive import block at the top and insert the archive connection after `aeron.connect()`:

Replace the imports section and the connection block:

```scala
package feed

import com.typesafe.config.ConfigFactory
import io.aeron.{Aeron, Publication}
import io.aeron.archive.client.AeronArchive
import io.aeron.archive.codecs.SourceLocation
import org.agrona.concurrent.{BackoffIdleStrategy, UnsafeBuffer}
import sbe.{InstrumentTickEncoder, MessageHeaderEncoder}

object FeedProcess extends App {
  val config     = ConfigFactory.load()
  val aeronDir   = config.getString("aeron.directory")
  val feedCfg    = config.getConfig("feed")
  val archiveCfg = config.getConfig("archive")
  val count      = feedCfg.getInt("instruments")
  val rate       = feedCfg.getInt("ticksPerSecond")
  val channel    = feedCfg.getString("channel")
  val streamId   = feedCfg.getInt("streamId")
  val ctrlChan   = archiveCfg.getString("controlChannel")
  val ctrlStream = archiveCfg.getInt("controlStreamId")

  val headerEncoder = new MessageHeaderEncoder()
  val tickEncoder   = new InstrumentTickEncoder()
  val buffer        = new UnsafeBuffer(java.nio.ByteBuffer.allocateDirect(512))
  val msgLength     = MessageHeaderEncoder.ENCODED_LENGTH + InstrumentTickEncoder.BLOCK_LENGTH

  val generator    = new TickGenerator(count)
  val rateLimiter  = new RateLimiter(rate)
  val idleStrategy = new BackoffIdleStrategy(100, 10, 1L, 1_000_000L)

  var running = true
  sys.addShutdownHook { running = false }

  println(s"Connecting to ArchivingMediaDriver at $aeronDir ...")
  val aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir))

  val archiveCtx = new AeronArchive.Context()
    .aeronDirectoryName(aeronDir)
    .controlRequestChannel(ctrlChan)
    .controlRequestStreamId(ctrlStream)
    .controlResponseChannel("aeron:ipc")
    .controlResponseStreamId(ctrlStream + 1)

  val archive = AeronArchive.connect(archiveCtx)
  archive.startRecording(channel, streamId, SourceLocation.LOCAL)
  println(s"Archive recording started on channel=$channel streamId=$streamId")

  val publication = aeron.addPublication(channel, streamId)
  println(s"Publishing to channel=$channel streamId=$streamId at $rate ticks/sec")
  println(s"Instruments: $count   Message size: $msgLength bytes")

  var totalTicks = 0L

  while (running) {
    var id = 1
    while (id <= count && running) {
      rateLimiter.await()

      val (bid, ask, last, vol) = generator.nextTick(id)

      headerEncoder.wrap(buffer, 0)
        .blockLength(InstrumentTickEncoder.BLOCK_LENGTH)
        .templateId(InstrumentTickEncoder.TEMPLATE_ID)
        .schemaId(InstrumentTickEncoder.SCHEMA_ID)
        .version(InstrumentTickEncoder.SCHEMA_VERSION)

      tickEncoder.wrap(buffer, MessageHeaderEncoder.ENCODED_LENGTH)
        .instrumentId(id)
        .bidPrice(bid)
        .askPrice(ask)
        .lastPrice(last)
        .volume(vol)
        .timestamp(System.nanoTime())

      var result = publication.offer(buffer, 0, msgLength)
      while (result < 0L && running) {
        if (result == Publication.CLOSED)
          throw new IllegalStateException("Publication closed unexpectedly")
        idleStrategy.idle()
        result = publication.offer(buffer, 0, msgLength)
      }
      idleStrategy.reset()
      totalTicks += 1
      id += 1
    }
  }

  println(s"Shutting down. Published $totalTicks ticks total.")
  publication.close()
  archive.close()
  aeron.close()
}
```

- [ ] **Step 5: Verify both modules compile**

Run: `sbt "driver/compile" "feed/compile"`
Expected: `[success]`

- [ ] **Step 6: Smoke-test archive writes to disk**

**Terminal 1:**
```bash
sbt "driver/run"
```
Wait for: `ArchivingMediaDriver running.`

**Terminal 2:**
```bash
sbt "feed/run"
```
Wait for: `Archive recording started on channel=aeron:ipc streamId=1`

After 10 seconds, in a third terminal:
```bash
ls -la /tmp/aeron-archive/
```
Expected: segment files (e.g., `0-1-1536.rec` or similar) growing in size.

Stop both with `Ctrl+C`.

- [ ] **Step 7: Commit**

```bash
git add modules/driver/ modules/feed/
git commit -m "feat: upgrade to ArchivingMediaDriver and enable tick recording (Phase 2 feed)"
```

---

### Task 10: PlatformProcess — archive replay on startup (Phase 2)

**Files:**
- Modify: `modules/platform/src/main/resources/application.conf`
- Modify: `modules/platform/src/main/scala/platform/PlatformProcess.scala`

**Interfaces:**
- Consumes: `AeronArchive`, `RecordingDescriptorConsumer`
- Consumes: config keys `archive.controlChannel`, `archive.controlStreamId`, `archive.replayChannel`, `archive.replayStreamId`

- [ ] **Step 1: Update `platform/application.conf`**

File: `modules/platform/src/main/resources/application.conf`

```hocon
aeron.directory = "/tmp/aeron"

platform {
  instruments = 500
  channel     = "aeron:ipc"
  streamId    = 1
}

archive {
  controlChannel  = "aeron:ipc"
  controlStreamId = 10
  replayChannel   = "aeron:ipc"
  replayStreamId  = 11
}
```

- [ ] **Step 2: Replace `PlatformProcess` with archive-aware version**

File: `modules/platform/src/main/scala/platform/PlatformProcess.scala`

```scala
package platform

import com.typesafe.config.ConfigFactory
import io.aeron.Aeron
import io.aeron.archive.client.{AeronArchive, RecordingDescriptorConsumer}
import io.aeron.logbuffer.{FragmentHandler, Header}
import org.agrona.DirectBuffer
import org.agrona.concurrent.BackoffIdleStrategy
import sbe.{InstrumentTickDecoder, MessageHeaderDecoder}
import common.InstrumentRegistry
import scala.collection.mutable

object PlatformProcess extends App {
  val config      = ConfigFactory.load()
  val aeronDir    = config.getString("aeron.directory")
  val platformCfg = config.getConfig("platform")
  val archiveCfg  = config.getConfig("archive")
  val count       = platformCfg.getInt("instruments")
  val channel     = platformCfg.getString("channel")
  val streamId    = platformCfg.getInt("streamId")
  val ctrlChan    = archiveCfg.getString("controlChannel")
  val ctrlStream  = archiveCfg.getInt("controlStreamId")
  val replayChan  = archiveCfg.getString("replayChannel")
  val replayStream = archiveCfg.getInt("replayStreamId")

  val registry      = InstrumentRegistry.generate(count)
  val stateMap      = mutable.HashMap.empty[Int, InstrumentState]
  val metrics       = new MetricsPrinter(count)
  val headerDecoder = new MessageHeaderDecoder()
  val tickDecoder   = new InstrumentTickDecoder()
  val idleStrategy  = new BackoffIdleStrategy(100, 10, 1L, 1_000_000L)

  val handler: FragmentHandler = (buffer: DirectBuffer, offset: Int, _: Int, _: Header) => {
    headerDecoder.wrap(buffer, offset, MessageHeaderDecoder.ENCODED_LENGTH, 0)
    tickDecoder.wrap(
      buffer,
      offset + MessageHeaderDecoder.ENCODED_LENGTH,
      headerDecoder.blockLength(),
      headerDecoder.version()
    )
    val id = tickDecoder.instrumentId()
    stateMap.get(id) match {
      case Some(existing) => stateMap.update(id, existing.applyTick(tickDecoder))
      case None           => stateMap.update(id, InstrumentState.fromTick(tickDecoder, registry))
    }
    metrics.ticksProcessed += 1
    metrics.instrumentsAlive = stateMap.size
  }

  var running = true
  sys.addShutdownHook { running = false }

  println(s"Connecting to ArchivingMediaDriver at $aeronDir ...")
  val aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir))

  val archiveCtx = new AeronArchive.Context()
    .aeronDirectoryName(aeronDir)
    .controlRequestChannel(ctrlChan)
    .controlRequestStreamId(ctrlStream)
    .controlResponseChannel("aeron:ipc")
    .controlResponseStreamId(ctrlStream + 1)

  val archive = AeronArchive.connect(archiveCtx)

  // ── Phase 2: replay archived ticks before going live ──────────────────────
  var latestRecordingId = -1L
  archive.listRecordingsForUri(
    0L, 100, channel, streamId,
    new RecordingDescriptorConsumer {
      override def onRecordingDescriptor(
        controlSessionId: Long, correlationId: Long, recordingId: Long,
        startTimestamp: Long, stopTimestamp: Long, startPosition: Long, stopPosition: Long,
        initialTermId: Int, segmentFileLength: Int, termBufferLength: Int, mtuLength: Int,
        sessionId: Int, recStreamId: Int, strippedChannel: String, originalChannel: String,
        sourceIdentity: String): Unit = latestRecordingId = recordingId
    }
  )

  if (latestRecordingId >= 0L) {
    println(s"Found recordingId=$latestRecordingId — replaying from position 0 ...")
    archive.startReplay(latestRecordingId, 0L, AeronArchive.NULL_LENGTH, replayChan, replayStream)

    val replaySub      = aeron.addSubscription(replayChan, replayStream)
    var imageConnected = false
    var replayDone     = false

    while (!replayDone && running) {
      val n = replaySub.poll(handler, 256)
      if (!imageConnected && replaySub.imageCount() > 0) {
        imageConnected = true
        println("Replay image connected — draining history ...")
      }
      if (imageConnected && replaySub.imageCount() == 0) {
        replayDone = true
      }
      idleStrategy.idle(n)
    }

    replaySub.close()
    println(s"Replay complete. stateMap has ${stateMap.size} instruments materialized.")
  } else {
    println("No archive recording found — starting from empty state (first run).")
  }
  // ── end Phase 2 replay ────────────────────────────────────────────────────

  val subscription = aeron.addSubscription(channel, streamId)
  println(s"Switched to live subscription on channel=$channel streamId=$streamId")
  println("stateMap starts EMPTY on first run — instruments materialize on first tick received")

  while (running) {
    val n = subscription.poll(handler, 256)
    idleStrategy.idle(n)
    metrics.maybePrint()
  }

  subscription.close()
  archive.close()
  aeron.close()
}
```

- [ ] **Step 3: Verify it compiles**

Run: `sbt "platform/compile"`
Expected: `[success]`

- [ ] **Step 4: Integration test — verify replay rebuilds state without waiting for live feed**

**Run 1 — build the archive:**

Terminal 1: `sbt "driver/run"` — wait for `ArchivingMediaDriver running`
Terminal 2: `sbt "platform/run"` — wait for `Switched to live subscription`
Terminal 3: `sbt "feed/run"` — wait 15 seconds until Platform prints `instruments alive: 500 / 500`

Stop **feed** (`Ctrl+C` in Terminal 3). Wait 3 seconds.
Stop **platform** (`Ctrl+C` in Terminal 2). Leave driver running.

**Run 2 — verify replay (DO NOT restart the feed):**

Terminal 2 (same terminal, restart platform only):
```bash
sbt "platform/run"
```

Expected output within a few seconds — **without Feed running**:
```
Found recordingId=0 — replaying from position 0 ...
Replay image connected — draining history ...
Replay complete. stateMap has 500 instruments materialized.
Switched to live subscription on channel=aeron:ipc streamId=1
```

This confirms Phase 2 success: all 500 entities rebuilt from archive in under 5 seconds, with no live feed and no database.

Stop all terminals with `Ctrl+C`.

- [ ] **Step 5: Commit**

```bash
git add modules/platform/
git commit -m "feat: PlatformProcess replays Aeron Archive on startup — no preload, no DB (Phase 2 complete)"
```

---

## Self-Review

**Spec coverage check:**

| Spec requirement | Covered by task |
|---|---|
| Two separate JVM processes on same machine | Tasks 4, 6, 8 |
| Aeron IPC `aeron:ipc` transport | Tasks 6, 8 |
| Standalone MediaDriver | Task 4 |
| SBE-encoded InstrumentTick (44 bytes) | Tasks 2, 6 |
| InstrumentRegistry (symbol table only preload) | Task 3 |
| TickGenerator random walk price model | Task 5 |
| Back-pressure handling via `offer()` return codes | Task 6 |
| `BackoffIdleStrategy` | Tasks 6, 8 |
| Lazy `stateMap` (starts empty) | Tasks 7, 8 |
| `InstrumentState.fromTick` / `applyTick` | Task 7 |
| MetricsPrinter every 5 seconds | Task 8 |
| 500 instruments materialize within ~10 seconds | Task 8 integration test |
| Phase 2: ArchivingMediaDriver | Task 9 |
| Phase 2: FeedProcess starts recording | Task 9 |
| Phase 2: PlatformProcess replays on startup | Task 10 |
| Phase 2: end-of-recording detection | Task 10 |
| Phase 2: switch to live subscription after replay | Task 10 |
| Restart time < 5s for 60s recording | Task 10 integration test |

All spec requirements are covered. No gaps.
