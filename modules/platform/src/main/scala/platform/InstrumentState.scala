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
