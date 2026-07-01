package common

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class InstrumentRegistrySpec extends AnyFlatSpec with Matchers {

  "InstrumentRegistry.generate" should "produce the correct number of entries" in {
    InstrumentRegistry.generate(10) should have size 10
  }

  it should "use 1-based instrument IDs" in {
    val reg = InstrumentRegistry.generate(5)
    reg.keys should contain allOf (1, 2, 3, 4, 5)
    reg should not contain key(0)
  }

  it should "format symbols as INST_XXXX" in {
    val reg = InstrumentRegistry.generate(3)
    reg(1) shouldBe "INST_0001"
    reg(2) shouldBe "INST_0002"
    reg(3) shouldBe "INST_0003"
  }

  it should "format four-digit-padded symbols for IDs above 9" in {
    val reg = InstrumentRegistry.generate(500)
    reg(9)   shouldBe "INST_0009"
    reg(10)  shouldBe "INST_0010"
    reg(100) shouldBe "INST_0100"
    reg(500) shouldBe "INST_0500"
  }
}
