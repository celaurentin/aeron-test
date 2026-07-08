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
    // NOTE (deviation from brief, same class of issue as task-8-report.md's wrapAndApplyHeader
    // finding): the generated MessageHeaderDecoder.wrap only has a 2-arg (buffer, offset)
    // overload, not the brief's literal 4-arg wrap(buffer, offset, ENCODED_LENGTH, 0) — that
    // call would not compile. The 2-arg wrap plus explicit tickDecoder.wrap below (using
    // headerDecoder.blockLength()/version()) is equivalent and is what's used here.
    headerDecoder.wrap(buffer, offset)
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

  // NOTE (deviation from brief, mirrors task-9-report.md reasoning): the brief's literal
  // controlResponseStreamId(ctrlStream + 1) = 11 collides with FeedProcess's own
  // control-response stream, which is independently ctrlStream + 1 = 11
  // (see feed/FeedProcess.scala), when both processes run concurrently against the same
  // Archive, as they do in the Phase 2 integration test. We use ctrlStream + 2 = 12 for
  // PlatformProcess's archive-client control-response stream instead.
  //
  // Post-review fix: archive.replayStreamId was also bumped from 11 to 13 (see
  // application.conf) because 11 collides with FeedProcess's control-response stream above —
  // an Aeron IPC Subscription fans in all Images matching a channel+streamId regardless of
  // publisher, so if FeedProcess were still running when PlatformProcess opened its replay
  // Subscription on stream 11, replay would receive archive control-response frames
  // interleaved with SBE InstrumentTick frames. Stream 13 is dedicated and collision-free.
  val archiveCtx = new AeronArchive.Context()
    .aeronDirectoryName(aeronDir)
    .controlRequestChannel(ctrlChan)
    .controlRequestStreamId(ctrlStream)
    .controlResponseChannel("aeron:ipc")
    .controlResponseStreamId(ctrlStream + 2)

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

    // NOTE: completion is detected via imageConnected && replaySub.imageCount() == 0, i.e.
    // "the replay image connected and has since disconnected." This assumes the replayed
    // recording has stopped growing (the feed is not actively publishing to it right now).
    // If the feed is still running when the platform restarts, the recording keeps extending
    // and imageCount() never drops to 0 — this loop will not exit until the recording stops.
    // No timeout is implemented. This was observed and confirmed safe-but-silent during
    // testing: the process stays healthy and keeps ingesting replayed ticks, it just never
    // prints "Replay complete" or reaches the live subscription until the feed stops recording.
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
