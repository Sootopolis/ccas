import java.net.URI
import java.security.MessageDigest

import scala.collection.mutable.ListBuffer
import scala.sys.process.{Process, ProcessLogger}

import sbt._
import sbt.Keys._
import sbt.io.{Hash, Using}

import Versions._

/** `findUnused`: fails on a public member nothing in `src/main` calls, found by find-unused in the compiled classes. See
  * docs/adr/0035-members-without-a-production-caller.md (#586).
  */
object FindUnused {
  val findUnused = taskKey[Unit]("Fail on a public member with no caller in production code")

  private val Package = "ccas"

  // Wide enough that no row of the tool's table wraps: `Row` reads one finding a line.
  private val TableWidth = "10000"
  // A row: `│ <symbol> │ <path>:<line>:<col> │`. The symbol and the path can both hold spaces.
  private val Bar       = '│'
  private val Row       = s"$Bar ($Package\\..*?) +$Bar (.+?:\\d+:\\d+) +$Bar".r
  private val Found     = """Found (\d+) unused explicits?""".r.unanchored // `Found 1 unused explicit`, singular (#636)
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
      check(findings, log)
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
  ): List[(String, String)] = {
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
      case (0, NoneFound) => Nil
      case (1, Found(count)) =>
        val rows = text.linesIterator.collect { case Row(symbol, at) => symbol -> at.stripPrefix(s"$base/") }.toList
        if (rows.size != count.toInt) unreadable(s"reported $count findings, of which ${rows.size} could be read")
        rows
      case _ => unreadable("no report this task can read")
    }
  }

  private def check(findings: List[(String, String)], log: Logger): Unit = {
    if (findings.nonEmpty) {
      log.error(
        "No caller in production code: delete each, or mark it `@unused` with a `//` reason if kept on purpose (ADR 0035)"
      )
      findings.sorted.foreach { case (symbol, at) => log.error(s"  $symbol  $at") }
      throw new MessageOnlyException(s"findUnused: ${findings.size} public member(s) without a production caller")
    }
    log.info("findUnused: every public member has a production caller")
  }
}
