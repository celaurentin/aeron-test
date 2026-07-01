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
