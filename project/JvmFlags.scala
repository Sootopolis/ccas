/** The two flags every JVM this build forks carries: the tests' and `findUnused`'s. See
  * docs/adr/0018-every-jvm-carries-the-same-two-flags.md (#231).
  */
object JvmFlags {
  val required: Seq[String] = Seq("--sun-misc-unsafe-memory-access=allow", "--enable-native-access=ALL-UNNAMED")
}
