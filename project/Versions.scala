object Versions {
  // core
  val vCcas  = "0.1.0-SNAPSHOT"
  val vScala = "3.9.0"
  // sbt's own version is pinned in project/build.properties, which is what the launcher reads. Deliberately not
  // mirrored here — see build.sbt.

  // libraries
  val vZio         = "2.1.27"
  val vZioConfig   = "4.1.2"
  val vZioHttp     = "3.11.4"
  val vZioJson     = "0.10.0"
  val vMagnum      = "2.0.0"
  val vPostgresql  = "42.7.14"
  val vHikari      = "7.1.0"
  val vUlidCreator = "5.2.4"
  val vZioCli      = "0.8.2"
  val vSlf4j       = "2.0.20"
  val vCron4s      = "0.8.2"
  val vAwsSdk      = "2.59.7"

  // tools
  // find-unused's GitHub release jar, which `sbt lint` runs only once it matches this digest (ADR 0035).
  val vFindUnused      = "0.7.0"
  val findUnusedSha256 = "feb4664cb23cec7d106a4c8008510beb25bbd3481aae04fc312e32c2f08e6c29"
}
