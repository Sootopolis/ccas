import java.net.URI
import java.security.MessageDigest

import scala.collection.mutable.ListBuffer
import scala.sys.process.{Process, ProcessLogger}

import sbt._
import sbt.Keys._
import sbt.io.{Hash, Using}

import Versions._

/** `findUnused`: the public members nothing in `src/main` calls, found by find-unused in the compiled classes and held
  * to the baseline: it fails on a member the baseline doesn't list and on a line that matches no member. See
  * docs/adr/0035-members-without-a-production-caller.md (#586).
  */
object FindUnused {
  val findUnused = taskKey[Unit]("Fail on a public member with no caller in production code that the baseline lacks")

  private val baselinePath = "project/find-unused-baseline.txt"
  private val Package      = "ccas"

  // Wide enough that no row of the tool's table wraps: `Row` reads one finding a line.
  private val TableWidth = "10000"
  // A row: `│ <symbol> │ <path>:<line>:<col> │`. The symbol and the path can both hold spaces.
  private val Bar       = '│'
  private val Row       = s"$Bar ($Package\\..*?) +$Bar (.+?:\\d+:\\d+) +$Bar".r
  private val Found     = """Found (\d+) unused explicits""".r.unanchored
  private val NoneFound = "No unused explicits found"

  // The CLI's fat jar, from the GitHub release: see ADR 0035 for why not Maven or sbt's resolver.
  private val jarUrl = s"https://github.com/mblink/find-unused/releases/download/v$vFindUnused/find-unused.jar"

  def settings: Seq[Setting[_]] = Seq(
    findUnused := {
      val log    = streams.value.log
      val base   = baseDirectory.value
      val dir    = target.value / "find-unused"
      val jar    = verifiedJar(dir, log)
      val report = dir / "explicits.txt"
      // Compile's classpath alone, so a member that only tests call is reported too (#392's `handleSingle`).
      val java     = javaHome.value.getOrElse(file(sys.props("java.home"))) / "bin" / "java"
      val findings = run(java, jar, (Compile / fullClasspath).value.files, base, report, log)
      check(findings, readBaseline(base / baselinePath), log)
    }
  )

  /** The tool's jar, downloaded the first time the task runs, and refused unless it matches the pinned digest. */
  private def verifiedJar(dir: File, log: Logger): File = {
    val jar = dir / s"find-unused-$vFindUnused.jar"
    if (!jar.exists) {
      log.info(s"findUnused: downloading $jarUrl")
      val partial = dir / s"${jar.getName}.part"
      IO.createDirectory(dir)
      // The JVM's default timeouts are infinite, so a stalled download would hold a push or CI job indefinitely.
      val connection = URI.create(jarUrl).toURL.openConnection()
      connection.setConnectTimeout(30000)
      connection.setReadTimeout(60000)
      Using.bufferedInputStream(connection.getInputStream)(in => IO.transfer(in, partial))
      IO.move(partial, jar)
    }
    val digest = Hash.toHex(MessageDigest.getInstance("SHA-256").digest(IO.readBytes(jar)))
    if (digest != findUnusedSha256) {
      IO.delete(jar)
      throw new MessageOnlyException(s"$jarUrl has sha256 $digest, not the pinned $findUnusedSha256: not running it")
    }
    jar
  }

  /** Each finding's symbol and its `path:line:col` relative to `base`. The tool's own output shows only on failure. */
  private def run(
    java: File,
    jar: File,
    classpath: Seq[File],
    base: File,
    report: File,
    log: Logger
  ): Map[String, String] = {
    IO.delete(report)
    IO.createDirectory(report.getParentFile)
    val command = Seq(java.getPath) ++ JvmFlags.required ++ Seq("-jar", jar.getPath, "explicits", "-p", Package) ++
      Seq("-d", base.getPath, "--no-color", "-w", TableWidth, "-o", report.getPath) ++
      classpath.flatMap(f => Seq("-c", f.getPath))
    val output = ListBuffer.empty[String]
    val exit   = Process(command, base) ! ProcessLogger(output += _, output += _)
    val text   = if (report.exists) IO.read(report) else ""

    def unreadable(why: String): Nothing = {
      output.foreach(log.error(_))
      throw new MessageOnlyException(s"find-unused exited with $exit and $why")
    }
    (exit, text.trim) match {
      case (0, NoneFound) => Map.empty
      case (1, Found(count)) =>
        val rows = text.linesIterator.collect { case Row(symbol, at) => symbol -> at.stripPrefix(s"$base/") }.toList
        if (rows.size != count.toInt) unreadable(s"reported $count findings, of which ${rows.size} could be read")
        rows.toMap
      case _ => unreadable("no report this task can read")
    }
  }

  /** The baseline's symbols, without its `#` comments. */
  private def readBaseline(file: File): Set[String] =
    IO.readLines(file).map(_.replaceFirst("#.*", "").trim).filter(_.nonEmpty).toSet

  private def check(findings: Map[String, String], baseline: Set[String], log: Logger): Unit = {
    val added = (findings.keySet -- baseline).toList.sorted
    val stale = (baseline -- findings.keySet).toList.sorted
    def list(heading: String, lines: Seq[String]): Unit =
      if (lines.nonEmpty) {
        log.error(heading)
        lines.foreach(line => log.error(s"  $line"))
      }
    list(
      "No caller in production code: delete each, or mark it `@unused` with a `//` reason if kept on purpose (ADR 0035)",
      added.map(symbol => s"$symbol  ${findings(symbol)}")
    )
    list(s"Lines in $baselinePath that match no finding now: remove them", stale)
    if (added.nonEmpty || stale.nonEmpty)
      throw new MessageOnlyException(s"findUnused: ${added.size} new, ${stale.size} stale")
    log.info(s"findUnused: no new public member without a production caller; ${baseline.size} in the baseline")
  }
}
