package common

object InstrumentRegistry {
  def generate(count: Int): Map[Int, String] =
    (1 to count).map(id => id -> f"INST_$id%04d").toMap
}
