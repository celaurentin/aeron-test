package feed

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TickGeneratorSpec extends AnyFlatSpec with Matchers {

  "TickGenerator" should "produce positive bid, ask, lastPrice, and volume" in {
    val gen = new TickGenerator(instrumentCount = 5, seed = 42L)
    for (_ <- 1 to 500; id <- 1 to 5) {
      val (bid, ask, last, volume) = gen.nextTick(id)
      assert(bid > 0.0, s"bid must be positive: $bid")
      assert(ask > bid, s"ask must be greater than bid: ask=$ask, bid=$bid")
      assert(last > 0.0, s"lastPrice must be positive: $last")
      assert(volume > 0L, s"volume must be positive: $volume")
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
