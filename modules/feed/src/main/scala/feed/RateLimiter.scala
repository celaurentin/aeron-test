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
