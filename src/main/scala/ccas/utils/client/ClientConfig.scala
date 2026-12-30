package ccas.utils.client

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.SQLException

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.connectZIO

@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)
final case class ClientConfig(
  configId: Long,
  configHash: String,
  // Rows from before #763 hold the top of the recovery ladder it retired as `maxInFlight`, and 0 for the three settings
  // that came with it: `paceHoldMins`, `maxBlockMins` and `serialAfterRefusals`.
  maxInFlight: Int,
  minRequestDelayMs: Long,
  paceHoldMins: Int,
  maxBlockMins: Int,
  serialAfterRefusals: Int,
  // retries
  max429Retries: Int,
  connectionRetryBaseSecs: Int,
  maxConnectionRetries: Int,
  serverErrorRetryBaseSecs: Int,
  maxServerErrorRetries: Int
) derives DbCodec {

  def computeHash: String = {
    val canonical =
      s"$maxInFlight|$minRequestDelayMs|$paceHoldMins|$maxBlockMins|$serialAfterRefusals|$max429Retries|$connectionRetryBaseSecs|$maxConnectionRetries|$serverErrorRetryBaseSecs|$maxServerErrorRetries"
    val digest = MessageDigest.getInstance("SHA-256")
    val bytes  = digest.digest(canonical.getBytes(StandardCharsets.UTF_8))
    bytes.map(b => String.format("%02x", b)).mkString
  }
}

object ClientConfig {

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""CREATE TABLE IF NOT EXISTS client_config (
              config_id                    BIGSERIAL PRIMARY KEY,
              config_hash                  TEXT NOT NULL UNIQUE,
              max_in_flight                INT NOT NULL,
              min_request_delay_ms         BIGINT NOT NULL,
              pace_hold_mins               INT NOT NULL,
              max_block_mins               INT NOT NULL,
              serial_after_refusals        INT NOT NULL,
              max429_retries               INT NOT NULL,
              connection_retry_base_secs   INT NOT NULL,
              max_connection_retries       INT NOT NULL,
              server_error_retry_base_secs INT NOT NULL,
              max_server_error_retries     INT NOT NULL
            )""".update.run()
    }

  /** Return the config_id for this set of values, inserting a new row only if no match exists. */
  def ensureConfig(item: ClientConfig): ZIO[PostgresClient, SQLException, Long] = {
    val hash = item.configHash
    connectZIO {
      sql"SELECT config_id FROM client_config WHERE config_hash = $hash"
        .query[Long].run().headOption
    }.someOrElseZIO {
      connectZIO {
        sql"""INSERT INTO client_config (
                config_hash, max_in_flight, min_request_delay_ms,
                pace_hold_mins, max_block_mins, serial_after_refusals,
                max429_retries, connection_retry_base_secs, max_connection_retries,
                server_error_retry_base_secs, max_server_error_retries
              ) VALUES (
                $hash, ${item.maxInFlight}, ${item.minRequestDelayMs},
                ${item.paceHoldMins}, ${item.maxBlockMins}, ${item.serialAfterRefusals},
                ${item.max429Retries}, ${item.connectionRetryBaseSecs}, ${item.maxConnectionRetries},
                ${item.serverErrorRetryBaseSecs}, ${item.maxServerErrorRetries}
              ) ON CONFLICT (config_hash) DO NOTHING""".update.run()
        sql"SELECT config_id FROM client_config WHERE config_hash = $hash".query[Long].run().head
      }
    }
  }
}
