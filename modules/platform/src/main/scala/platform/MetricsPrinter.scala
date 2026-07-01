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
