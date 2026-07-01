package driver

import com.typesafe.config.ConfigFactory
import io.aeron.driver.MediaDriver

object MediaDriverProcess extends App {
  val config   = ConfigFactory.load()
  val aeronDir = config.getString("aeron.directory")

  val ctx = new MediaDriver.Context()
    .aeronDirectoryName(aeronDir)
    .dirDeleteOnStart(true)
    .dirDeleteOnShutdown(true)

  println(s"Starting standalone MediaDriver at $aeronDir ...")
  val driver = MediaDriver.launch(ctx)
  println("MediaDriver running. Press Ctrl+C to stop.")

  sys.addShutdownHook {
    println("Shutting down MediaDriver ...")
    driver.close()
  }

  Thread.currentThread().join()
}
