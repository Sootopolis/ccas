import _root_.scalafix.sbt.{BuildInfo => ScalafixBuildInfo}
import _root_.snapshot4s.{BuildInfo => Snapshot4sBuildInfo}

import Versions.*

ThisBuild / version      := vCcas
ThisBuild / scalaVersion := vScala
// No `ThisBuild / sbtVersion` override: sbt already knows which sbt is running, and the launcher takes that from
// project/build.properties regardless. Assigning it from a second pin only creates a copy that can silently
// disagree with the one that decides anything.

// modules
libraryDependencies ++= Seq(
  // zio
  "dev.zio" %% "zio"               % vZio,
  "dev.zio" %% "zio-test"          % vZio % Test,
  "dev.zio" %% "zio-test-sbt"      % vZio % Test,
  "dev.zio" %% "zio-test-magnolia" % vZio % Test,

  // snapshot4s — file snapshots of operator-facing text (#455); the version is the sbt plugin's, pinned in plugins.sbt
  "com.siriusxm" %% "snapshot4s-core" % Snapshot4sBuildInfo.snapshot4sVersion % Test,

  // zio-json
  "dev.zio" %% "zio-json" % vZioJson,

  // zio-config
  "dev.zio" %% "zio-config"          % vZioConfig,
  "dev.zio" %% "zio-config-magnolia" % vZioConfig,
  "dev.zio" %% "zio-config-typesafe" % vZioConfig,

  // zio-http
  "dev.zio" %% "zio-http" % vZioHttp,

  // magnum
  "com.augustnagro" %% "magnum" % vMagnum,

  // postgresql
  "org.postgresql" % "postgresql" % vPostgresql,

  // connection pool
  "com.zaxxer" % "HikariCP" % vHikari,

  // ulid
  "com.github.f4b6a3" % "ulid-creator" % vUlidCreator,

  // zio-cli (CLI parsing — ZIO-native; our own code draws the help screens and the shell completions)
  "dev.zio" %% "zio-cli" % vZioCli,

  // cron4s — wall-clock CRON schedule triggers (6-field; java.time next/prev via cron4s.lib.javatime)
  "com.github.alonsodomin.cron4s" %% "cron4s-core" % vCron4s,

  // AWS S3 SDK v2 — response-body blob store off metered Postgres (BodyStore → Cloudflare R2, #191). Sync client
  // wrapped in attemptBlockingInterrupt (matches the JDBC idiom); url-connection-client is the JDK-HttpURLConnection
  // transport. Endpoint override points the S3 API at R2/B2/MinIO.
  //
  // The exclusions are what actually keep the other two transports off the classpath — `s3` pulls both transitively,
  // and until they were excluded netty-nio-client put Netty 4.1 alongside the 4.2 zio-http selects. The two lines
  // share 192 fully-qualified class names (4.1's netty-codec vs 4.2's netty-codec-base + netty-codec-compression
  // split), so which copy of `ByteToMessageDecoder` and the gzip decompressors loads is decided by classpath order
  // alone. Measured at 2.54.2 the jar saving is minor (103 -> 100); the version skew is the reason.
  ("software.amazon.awssdk" % "s3" % vAwsSdk)
    .exclude("software.amazon.awssdk", "netty-nio-client")
    .exclude("software.amazon.awssdk", "apache-client"),
  "software.amazon.awssdk" % "url-connection-client" % vAwsSdk,

  // No-op SLF4J binding: we log via ZIO, not SLF4J. Without a binding, transitive SLF4J users (netty, etc.) print
  // "No SLF4J providers were found" on every CLI invocation; the NOP binding silences that library noise.
  // Not what routes Netty to JUL, despite sitting next to it: Netty rejects a NOP binding, and no binding at all is a
  // NOP binding too. What `NettyTailNoise` needs is that no *real* binding (or transitive `log4j-core`) ever arrives —
  // one would move Netty off JUL and silently retire that filter. `TestNettyTailNoise` pins the resolution.
  "org.slf4j" % "slf4j-nop" % vSlf4j
)

scalacOptions ++= Seq(
  "--deprecation",
  "--feature",
  "-Wunused:all",
  "-Wshadow:all",
  "-Wvalue-discard",
  // In every build, not only CI's: one set of flags keeps the pre-push hook and CI in agreement, and changing the flags
  // recompiles everything.
  "-Werror",
  "-Xmax-inlines:64"
)

// Suites run one-at-a-time. The test suite shares three process-global resources that concurrent suites race on:
// the OS process table / memory (the `<shell> -n` completion checks spawn subprocesses that fail to fork under
// parallel-suite memory pressure), the JVM's `System.out` (TestProgressBar swaps it process-wide to capture output),
// and — historically — DB rows (now isolated per-suite via FreshSchemaLayer). Disabling cross-suite parallelism
// removes the contention at its root rather than masking it with `@@ TestAspect.flaky` retries. Cost is small: the
// suite is DB-I/O-bound, so serialising adds ~11s to the test phase (~17s -> ~28s), not a multiple. Tracked: #65.
Test / parallelExecution := false

// The test JVM is the one `.jvmopts` cannot reach, and `run` is deliberately not forked. See
// docs/adr/0018-every-jvm-carries-the-same-two-flags.md (#231).
Test / fork := true
Test / javaOptions ++= JvmFlags.required

// A failed snapshot leaves its output in `snapshot4sDirectory`, a passing one doesn't clear it, and
// `snapshot4sPromote` applies whatever is there; so without this, a promote can restore a failure fixed since (#455).
Test / testOptions += {
  val outputs = snapshot4sDirectory.value
  Tests.Setup(() => IO.delete(outputs))
}

// scalafmt runs before scalafix: a wrap can leave a multi-line lambda in parens, which `MultilineBlockBraces` flags,
// and scalafix's output is already formatted (#214).
// `findUnused` has nothing to rewrite, so `lintFix` leaves it out (ADR 0035).
addCommandAlias("lint", "scalafmtCheckAll; scalafmtSbtCheck; scalafixAll --check; findUnused")
addCommandAlias("lintFix", "scalafmtAll; scalafmtSbt; scalafixAll")

// Compiling formats the sources first, so a diff is formatted before anyone reads it. Never in CI, which has to report
// an unformatted file rather than fix its own copy.
ThisBuild / scalafmtOnCompile := !sys.env.contains("CI")

lazy val root = (project in file("."))
  .enablePlugins(BuildInfoPlugin, JavaAppPackaging, Snapshot4sPlugin)
  .settings(FindUnused.settings)
  .settings(
    name := "ccas",
    // `sbt stage` emits two launchers: `bin/ccas` (primary, the CLI) and a forwarder
    // `bin/ccas-server` for the deployable server entry. Pin discoveredMainClasses so
    // native-packager only forwards CcasServer, not every ZIOAppDefault app.
    Compile / mainClass             := Some("ccas.cli.Main"),
    executableScriptName            := "ccas",
    Compile / discoveredMainClasses := Seq("ccas.cli.Main", "ccas.server.CcasServer"),
    // native-packager's stage pulls packagedArtifacts, which builds the javadoc + sources jars
    // only for universalDepMappings to discard them — and scaladoc now fails outright reading
    // cron4s-core's TASTy (its JVM jar bakes in scalajs-stubs annotations like JSExportTopLevel
    // that don't resolve on a JVM classpath). Nothing consumes these jars; skip them.
    Compile / packageDoc / publishArtifact := false,
    Compile / packageSrc / publishArtifact := false,
    buildInfoKeys                          := Seq(name, version, scalaVersion, sbtVersion),
    buildInfoPackage                       := "ccas.info",
    // Local scalafix rules (src/scalafix), compiled against scalafix-core's Scala 2.13 build. See
    // docs/adr/0025-conventions-checked-by-scalafix.md.
    libraryDependencies ++= Seq(
      ("ch.epfl.scala" %% "scalafix-core" % ScalafixBuildInfo.scalafixVersion).cross(CrossVersion.for3Use2_13) %
        ScalafixConfig,
      "org.scala-lang" %% "scala3-library" % scalaVersion.value % ScalafixConfig
    ),
    // Without this, scalafmt checks the Compile and Test sources but not these rules.
    ScalafmtPlugin.scalafmtConfigSettings(ScalafixConfig),
    // Test fixtures may read the wall clock and reach any package layer, which `.scalafix.conf` refuses in src/main
    // (#509, #504).
    Test / scalafixConfig := Some(file(".scalafix-test.conf")),
    // The launcher's copy of the two flags, and the only one that probes the JDK — it can meet a version neither
    // `.sdkmanrc` nor CI pins. See docs/adr/0018-every-jvm-carries-the-same-two-flags.md (#231).
    bashScriptExtraDefines ++= Seq(
      // Valid since JDK 17 and harmless on older ones, so this one is added unconditionally.
      "addJava \"--enable-native-access=ALL-UNNAMED\"",
      """java_major=$("${java_cmd:-java}" -version 2>&1 | head -n1 | sed -E 's/.*version "?([0-9]+).*/\1/')""",
      """if [ "${java_major:-0}" -ge 23 ] 2>/dev/null; then addJava "--sun-misc-unsafe-memory-access=allow"; fi""",
      // The launcher otherwise takes `--`, `-d` and `-h` for itself, so they never reach `ccas` (#564). `bin/ccas-server`
      // runs this same script with `-main`, which it must still read.
      """if [ "$1" != "-main" ]; then set -- -- "$@"; fi"""
    )
  )
