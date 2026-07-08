package driver

import com.typesafe.config.ConfigFactory
import io.aeron.archive.{Archive, ArchivingMediaDriver}
import io.aeron.archive.client.AeronArchive
import io.aeron.driver.MediaDriver

object MediaDriverProcess extends App {
  val config     = ConfigFactory.load()
  val aeronDir   = config.getString("aeron.directory")
  val archiveCfg = config.getConfig("archive")
  val archiveDir = archiveCfg.getString("directory")
  val ctrlChan   = archiveCfg.getString("controlChannel")
  val ctrlStream = archiveCfg.getInt("controlStreamId")

  val driverCtx = new MediaDriver.Context()
    .aeronDirectoryName(aeronDir)
    .dirDeleteOnStart(true)
    .dirDeleteOnShutdown(true)

  // NOTE (deviation from brief, see task-9-report.md): Aeron 1.44 rejects an IPC
  // Archive.Context.controlChannel outright ("must be UDP media"). Since this whole
  // demo is single-host and IPC-only, we disable the UDP remote control channel and
  // rely on the archive's local (IPC) control channel instead, which is what
  // FeedProcess's AeronArchive.Context (controlRequestChannel/StreamId) actually
  // connects to. Disabling the remote control channel also requires an explicit
  // replicationChannel and an archiveClientContext.controlResponseChannel; neither is
  // functionally exercised in this demo (no cross-archive replication), so a private,
  // unused IPC control-response stream (ctrlStream + 100) is used to keep it clearly
  // out of the way of the streamId=11-13 control-response/replay range used elsewhere
  // (see the streamId table in README.md's Configuration section for the full map).
  val archiveCtx = new Archive.Context()
    .aeronDirectoryName(aeronDir)
    .archiveDirectoryName(archiveDir)
    .controlChannelEnabled(false)
    .localControlChannel(ctrlChan)
    .localControlStreamId(ctrlStream)
    .replicationChannel(ctrlChan)
    .archiveClientContext(
      new AeronArchive.Context()
        .controlResponseChannel(ctrlChan)
        .controlResponseStreamId(ctrlStream + 100)
    )
    .deleteArchiveOnStart(true)

  println(s"Starting ArchivingMediaDriver at $aeronDir (archive: $archiveDir) ...")
  val archivingDriver = ArchivingMediaDriver.launch(driverCtx, archiveCtx)
  println("ArchivingMediaDriver running. Press Ctrl+C to stop.")

  sys.addShutdownHook {
    println("Shutting down ArchivingMediaDriver ...")
    archivingDriver.close()
  }

  Thread.currentThread().join()
}
