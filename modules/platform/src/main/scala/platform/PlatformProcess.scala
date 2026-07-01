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
    tickDecoder.wrapAndApplyHeader(buffer, offset, headerDecoder)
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
