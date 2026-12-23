package ccas.utils

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

private val MinuteUtc = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'UTC'")

/** An instant as an operator reads it, cut to the minute: `2026-12-22 23:34 UTC`. */
extension (instant: Instant) def displayUtc: String = instant.atOffset(ZoneOffset.UTC).format(MinuteUtc)
