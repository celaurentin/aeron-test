val aeronVersion     = "1.44.0"
val sbeVersion       = "1.30.0"
val configVersion    = "1.4.3"
val scalatestVersion = "3.2.18"
val scala213         = "2.13.14"

// Separate ivy config for SBE tool — not included in runtime classpath
val SbeGen = config("sbegen").hide

lazy val root = (project in file("."))
  .aggregate(common, driver, feed, platform)
  .settings(
    name         := "aeron-test",
    scalaVersion := scala213,
    publish / skip := true
  )

lazy val common = (project in file("modules/common"))
  .configs(SbeGen)
  .settings(
    name         := "common",
    scalaVersion := scala213,
    ivyConfigurations += SbeGen,
    libraryDependencies ++= Seq(
      "io.aeron"          % "aeron-client" % aeronVersion,
      "com.typesafe"      % "config"       % configVersion,
      "org.scalatest"    %% "scalatest"    % scalatestVersion % Test,
      "uk.co.real-logic"  % "sbe-tool"     % sbeVersion       % SbeGen
    ),
    Compile / sourceGenerators += Def.task {
      val schema = (Compile / resourceDirectory).value / "sbe" / "instrument-tick.xml"
      val outDir = (Compile / sourceManaged).value / "sbe"
      IO.createDirectory(outDir)
      val cp = Classpaths.managedJars(SbeGen, Set("jar"), update.value).files
      val jvmArgs = List(
        s"-Dsbe.output.dir=${outDir.absolutePath}",
        "-Dsbe.target.language=Java"
      )
      Fork.java(
        ForkOptions(),
        jvmArgs ::: List(
          "-cp", cp.mkString(java.io.File.pathSeparator),
          "uk.co.real_logic.sbe.SbeTool",
          schema.absolutePath
        )
      )
      (outDir ** "*.java").get
    }.taskValue
  )

lazy val driver = (project in file("modules/driver"))
  .dependsOn(common)
  .settings(
    name         := "driver",
    scalaVersion := scala213,
    libraryDependencies ++= Seq(
      "io.aeron" % "aeron-driver"  % aeronVersion,
      "io.aeron" % "aeron-archive" % aeronVersion
    )
  )

lazy val feed = (project in file("modules/feed"))
  .dependsOn(common)
  .settings(
    name         := "feed",
    scalaVersion := scala213,
    libraryDependencies ++= Seq(
      "io.aeron"      % "aeron-client"  % aeronVersion,
      "io.aeron"      % "aeron-archive" % aeronVersion,
      "com.typesafe"  % "config"        % configVersion,
      "org.scalatest" %% "scalatest"    % scalatestVersion % Test
    )
  )

lazy val platform = (project in file("modules/platform"))
  .dependsOn(common)
  .settings(
    name         := "platform",
    scalaVersion := scala213,
    libraryDependencies ++= Seq(
      "io.aeron"      % "aeron-client"  % aeronVersion,
      "io.aeron"      % "aeron-archive" % aeronVersion,
      "com.typesafe"  % "config"        % configVersion,
      "org.scalatest" %% "scalatest"    % scalatestVersion % Test
    )
  )
