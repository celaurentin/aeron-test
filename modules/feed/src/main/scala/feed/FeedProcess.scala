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
