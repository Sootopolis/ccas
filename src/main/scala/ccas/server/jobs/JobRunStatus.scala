package ccas.server.jobs

import zio.json.JsonCodec

import ccas.utils.sql.EnumSql

enum JobRunStatus derives JsonCodec {
  case Running, Completed, Failed, Cancelled
}

object JobRunStatus extends EnumSql[JobRunStatus]
