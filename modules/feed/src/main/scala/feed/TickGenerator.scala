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
