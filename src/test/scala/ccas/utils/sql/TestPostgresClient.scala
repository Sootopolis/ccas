package ccas.utils.sql

import java.sql.DriverManager

import com.typesafe.config.{ConfigFactory, ConfigResolveOptions}
import com.zaxxer.hikari.HikariDataSource
import org.postgresql.util.PSQLException
import zio.{durationInt, ZIO}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.utils.config.Settings

object TestPostgresClient extends ZIOSpecDefault {
  override def spec: Spec[Any, Throwable] = suite("TestPostgresClient")(
    suite("DB-backed")(
      testIsHikariDataSource,
      testPoolConfigApplied,
      testConnectionFunctional,
      testSchemaOverride,
      testPoolClosesOnScopeExit,
      testInvalidSchemaRejected,
      testMakeBuildsWithoutSchema,
      testConfiguredAddressIsLiveAddress
    ).provideShared(
      FreshSchemaLayer("test_dsl")
    ),
    testChannelBindingReachesDriver,
    testResolveSchema,
    testIdleLimit,
    testNormaliseJdbcUrl,
    testDatabaseAddress,
    testExportedDatabaseUrlIgnored,
    testUrlIgnoresDbPort,
    testDataSourcePort
  ) @@ TestAspect.sequential

  // `.env.example` ships `DB_PORT=` to fill in, and a URL never uses it, so it mustn't stop one from loading.
  private def testUrlIgnoresDbPort = test("a database given by URL loads and resolves whatever DB_PORT holds") {
    def withPort(port: String) =
      Settings.from(
        ConfigFactory
          .parseString(
            s"""database { url = "postgresql://ccas@db.example:5432/ccas", dataSource.portNumber = "$port" }"""
          )
          .withFallback(ConfigFactory.load())
      )
    for {
      blank <- withPort("").section[DatabaseConfig]("database")
      word  <- withPort("abc").section[DatabaseConfig]("database")
    } yield assertTrue(PostgresClient.resolveConnection(blank).isRight, PostgresClient.resolveConnection(word).isRight)
  }

  private def testDataSourcePort = test("without a URL, a blank DB_PORT reads as unset and a word as not a number") {
    for {
      config <- TestDatabases.configured
    } yield {
      def withPort(port: String) =
        PostgresClient.resolveConnection(config.copy(dataSource = config.dataSource.copy(portNumber = Some(port))))
      assertTrue(
        withPort(" ").left.exists(_.contains("(DB_PORT) is not set")),
        withPort("abc").left.exists(_.contains("(DB_PORT) is not a number")),
        withPort("5432").isRight
      )
    }
  }

  // pgjdbc ignores a parameter it does not know, so a misspelt rename would pass every string test and protect nothing.
  // Without TLS, pgjdbc refuses `channelBinding=require` whichever way the server asks to authenticate (trust, md5,
  // SCRAM), so the refusal shows the parameter arrived. No schema is touched, so no `FreshSchemaLayer`.
  private def testChannelBindingReachesDriver =
    test("channel_binding=require reaches pgjdbc, which refuses a login it cannot bind") {
      val ds = ConfigFactory.load().getConfig("database.dataSource")
      val url = s"postgresql://${ds.getString("serverName")}:${ds.getInt("portNumber")}/" +
        s"${ds.getString("databaseName")}?sslmode=disable&channel_binding=require"
      for {
        resolved <- ZIO.fromEither(PostgresClient.normaliseJdbcUrl(url)).mapError(new IllegalArgumentException(_))
        exit <- ZIO.attemptBlocking {
          DriverManager.getConnection(resolved.jdbcUrl, ds.getString("user"), ds.getString("password")).close()
        }.exit
      } yield assertTrue(
        exit.causeOption.flatMap(_.failureOption).exists {
          case e: PSQLException => e.getMessage.toLowerCase.contains("channel binding")
          case _                => false
        }
      )
    }

  // A shell that exports DATABASE_URL — the `wip` worktree's direnv does — must not redirect the suite. Merges the
  // classpath `application.conf` files the way `ConfigFactory.load()` does, with a stand-in for the exported variable,
  // and reads the section as every pool does.
  private def testExportedDatabaseUrlIgnored = test("an exported DATABASE_URL does not reach the test config") {
    val exported = ConfigFactory.parseString("""DATABASE_URL = "jdbc:postgresql://elsewhere:5432/production"""")
    val resolved = ConfigFactory
      .parseResources("application.conf")
      .withFallback(exported)
      .resolve(ConfigResolveOptions.defaults().setUseSystemEnvironment(false))
    for {
      database <- Settings.from(resolved).section[DatabaseConfig]("database")
    } yield assertTrue(database.url.isEmpty, database.dataSource.databaseName.contains("ccas_test"))
  }

  private def testIdleLimit = suite("idleLimit")(
    test("a transaction may idle for half the socket timeout") {
      assertTrue(PostgresClient.idleLimit(60).contains(30.seconds))
    },
    // Without a socket timeout only TCP keepalive notices a drop, long after the server's own limit, which 0 would lift.
    test("no socket timeout leaves the server's idle limit in place") {
      assertTrue(PostgresClient.idleLimit(0).isEmpty)
    }
  )

  // Pure resolveSchema cases — no DB / PostgresClient service needed. A blank `DB_SCHEMA` reaches here as a present
  // value, so it must read as no schema (#92).
  private def testResolveSchema = suite("resolveSchema")(
    test("a configured schema resolves") {
      assertTrue(PostgresClient.resolveSchema(None, Some("public")).contains("public"))
    },
    test("no configured schema resolves to None") {
      assertTrue(PostgresClient.resolveSchema(None, None).isEmpty)
    },
    test("empty value resolves to None") {
      assertTrue(PostgresClient.resolveSchema(None, Some("")).isEmpty)
    },
    test("whitespace value resolves to None") {
      assertTrue(PostgresClient.resolveSchema(None, Some("   ")).isEmpty)
    },
    test("explicit schema wins over none configured") {
      assertTrue(PostgresClient.resolveSchema(Some("override"), None).contains("override"))
    },
    test("explicit schema wins over a configured one") {
      assertTrue(PostgresClient.resolveSchema(Some("override"), Some("public")).contains("override"))
    }
  )

  // Pure normaliseJdbcUrl cases — no DB needed. The libpq URI is what every managed provider hands out and pgjdbc
  // rejects it outright (`acceptsURL` is false for the scheme, and userinfo credentials parse to null even with a
  // `jdbc:` prefix), so the conversion is the difference between a working paste and Hikari's opaque
  // "Failed to get driver instance".
  private def testNormaliseJdbcUrl = suite("normaliseJdbcUrl")(
    test("libpq URI converts, lifting userinfo credentials out of the URL") {
      val resolved =
        PostgresClient.normaliseJdbcUrl("postgresql://ccas_owner:s3cret@ep-x.neon.tech/ccas?sslmode=require")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql://ep-x.neon.tech/ccas?sslmode=require"),
        resolved.flatMap(_.user.toRight("")).contains("ccas_owner"),
        resolved.flatMap(_.password.toRight("")).contains("s3cret")
      )
    },
    test("postgres:// scheme is accepted as well as postgresql://") {
      val resolved = PostgresClient.normaliseJdbcUrl("postgres://u:p@host:5433/db")
      assertTrue(resolved.map(_.jdbcUrl).contains("jdbc:postgresql://host:5433/db"))
    },
    test("channel_binding becomes pgjdbc's channelBinding in place, others preserved in order") {
      val resolved = PostgresClient.normaliseJdbcUrl(
        "postgresql://u:p@host/db?sslmode=require&channel_binding=require&ApplicationName=ccas"
      )
      assertTrue(
        resolved
          .map(_.jdbcUrl)
          .contains("jdbc:postgresql://host/db?sslmode=require&channelBinding=require&ApplicationName=ccas")
      )
    },
    test("a JDBC URL's channelBinding passes through") {
      val resolved =
        PostgresClient.normaliseJdbcUrl("jdbc:postgresql://host/db?user=u&password=p&channelBinding=require")
      assertTrue(resolved.map(_.jdbcUrl).contains("jdbc:postgresql://host/db?channelBinding=require"))
    },
    test("query credentials are lifted out of an existing JDBC URL") {
      val resolved = PostgresClient.normaliseJdbcUrl("jdbc:postgresql://host/db?user=u&password=p&sslmode=require")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql://host/db?sslmode=require"),
        resolved.flatMap(_.user.toRight("")).contains("u"),
        resolved.flatMap(_.password.toRight("")).contains("p")
      )
    },
    test("a JDBC URL with no query survives unchanged") {
      val resolved = PostgresClient.normaliseJdbcUrl("jdbc:postgresql://host:5432/db")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql://host:5432/db"),
        resolved.map(_.user).contains(None),
        resolved.map(_.password).contains(None)
      )
    },
    test("userinfo credentials in a jdbc: URL are lifted rather than mis-parsed as a port") {
      // pgjdbc's own parseURL returns null for this shape ("invalid port number: p@host"), so accepting the
      // half-converted paste is strictly better than passing it through.
      val resolved = PostgresClient.normaliseJdbcUrl("jdbc:postgresql://u:p@host/db")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql://host/db"),
        resolved.flatMap(_.user.toRight("")).contains("u")
      )
    },
    test("an explicit query credential wins over userinfo") {
      val resolved = PostgresClient.normaliseJdbcUrl("postgresql://ignored:ignored@host/db?user=real&password=realpw")
      assertTrue(
        resolved.flatMap(_.user.toRight("")).contains("real"),
        resolved.flatMap(_.password.toRight("")).contains("realpw")
      )
    },
    test("userinfo percent-escapes decode, and '+' stays a literal plus") {
      val resolved = PostgresClient.normaliseJdbcUrl("postgresql://u:p%40ss%2Fw+d@host/db")
      assertTrue(resolved.flatMap(_.password.toRight("")).contains("p@ss/w+d"))
    },
    test("userinfo decodes multi-byte UTF-8 escapes as one character") {
      val resolved = PostgresClient.normaliseJdbcUrl("postgresql://u:caf%C3%A9@host/db")
      assertTrue(resolved.flatMap(_.password.toRight("")).contains("café"))
    },
    test("query credentials decode with pgjdbc's rules, where '+' is a space") {
      val resolved = PostgresClient.normaliseJdbcUrl("jdbc:postgresql://host/db?user=u&password=a+b%40c")
      assertTrue(resolved.flatMap(_.password.toRight("")).contains("a b@c"))
    },
    test("an unescaped '@' in the password splits at the last one") {
      val resolved = PostgresClient.normaliseJdbcUrl("postgresql://u:p@ss@host/db")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql://host/db"),
        resolved.flatMap(_.password.toRight("")).contains("p@ss")
      )
    },
    test("an '@' inside a query value does not confuse the host split") {
      val resolved = PostgresClient.normaliseJdbcUrl("jdbc:postgresql://host/db?user=u&password=a@b")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql://host/db"),
        resolved.flatMap(_.password.toRight("")).contains("a@b")
      )
    },
    test("a non-Postgres jdbc: URL passes through untouched") {
      val resolved = PostgresClient.normaliseJdbcUrl("jdbc:h2:mem:test")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:h2:mem:test"),
        resolved.map(_.user).contains(None)
      )
    },
    test("a blank URL is rejected with the expected shapes named") {
      val err = PostgresClient.normaliseJdbcUrl("   ").left.toOption.getOrElse("")
      assertTrue(err.contains("blank"), err.contains("jdbc:postgresql://"), err.contains("postgresql://"))
    },
    test("an unrecognised scheme is rejected without echoing the URL") {
      val err = PostgresClient.normaliseJdbcUrl("mysql://u:hunter2@host/db").left.toOption.getOrElse("")
      assertTrue(err.contains("unrecognised scheme"), !err.contains("hunter2"))
    },
    test("a host-less libpq URI is rejected, naming the local-socket case") {
      val err = PostgresClient.normaliseJdbcUrl("postgresql:///db").left.toOption.getOrElse("")
      assertTrue(err.contains("no host"), err.contains("local-socket"))
    },
    test("a host-less JDBC URL keeps its empty host, with its query credentials lifted out") {
      val resolved =
        PostgresClient.normaliseJdbcUrl("jdbc:postgresql:///ccas?user=alice&password=hunter2&sslmode=disable")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql:///ccas?sslmode=disable"),
        resolved.flatMap(_.user.toRight("")).contains("alice"),
        resolved.flatMap(_.password.toRight("")).contains("hunter2")
      )
    },
    test("a host-less JDBC URL has its userinfo credentials lifted out") {
      // pgjdbc rejects this shape as written, and logs the rejection with the password in it as the port.
      val resolved = PostgresClient.normaliseJdbcUrl("jdbc:postgresql://alice:hunter2@/ccas")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql:///ccas"),
        resolved.flatMap(_.user.toRight("")).contains("alice"),
        resolved.flatMap(_.password.toRight("")).contains("hunter2")
      )
    },
    test("a JDBC URL with no '//' has its query credentials lifted out") {
      val resolved =
        PostgresClient.normaliseJdbcUrl("jdbc:postgresql:ccas?user=alice&password=hunter2&sslmode=disable")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql:ccas?sslmode=disable"),
        resolved.flatMap(_.user.toRight("")).contains("alice"),
        resolved.flatMap(_.password.toRight("")).contains("hunter2")
      )
    },
    test("a '?' before the '@' is rejected without echoing the URL") {
      val errors = List(
        "postgresql://alice:1234?x9@host/db",
        "jdbc:postgresql://alice:1234?x9@host/db",
        "jdbc:postgresql://alice:1234?x9@/db"
      ).map(PostgresClient.normaliseJdbcUrl(_).left.toOption.getOrElse(""))
      assertTrue(
        errors.forall(_.contains("percent-encode")),
        !errors.exists(err => err.contains("alice") || err.contains("1234") || err.contains("x9"))
      )
    },
    test("a repeated credential parameter takes the last, as pgjdbc does") {
      val resolved = PostgresClient.normaliseJdbcUrl("jdbc:postgresql://host/db?user=first&user=second")
      assertTrue(resolved.flatMap(_.user.toRight("")).contains("second"))
    },
    test("scheme matching is case-insensitive") {
      val resolved  = PostgresClient.normaliseJdbcUrl("PostgreSQL://u:p@Host/db?sslmode=require")
      val shorthand = PostgresClient.normaliseJdbcUrl("JDBC:PostgreSQL:Ccas")
      assertTrue(
        resolved.map(_.jdbcUrl).contains("jdbc:postgresql://Host/db?sslmode=require"),
        shorthand.map(_.jdbcUrl).contains("jdbc:postgresql:Ccas")
      )
    },
    test("further libpq-only parameters are dropped") {
      val resolved = PostgresClient.normaliseJdbcUrl(
        "postgresql://u:p@host/db?connect_timeout=10&target_session_attrs=read-write&sslmode=require"
      )
      assertTrue(resolved.map(_.jdbcUrl).contains("jdbc:postgresql://host/db?sslmode=require"))
    }
  )

  // Through `normaliseJdbcUrl` first, as `live` does: the address is read from the URL Hikari is handed, never the raw
  // config value. A rendered address is printed and logged, so no credential may survive into it.
  private def addressOf(raw: String): Option[DatabaseAddress] =
    PostgresClient.normaliseJdbcUrl(raw).toOption.flatMap(resolved => PostgresClient.databaseAddress(resolved.jdbcUrl))

  private def testDatabaseAddress = suite("databaseAddress")(
    test("a libpq URI's address is host, port and database, without its userinfo credentials") {
      val rendered = addressOf("postgresql://alice:hunter2@ep-x.neon.tech:5432/neondb?sslmode=require").map(_.render)
      assertTrue(
        rendered.contains("ep-x.neon.tech:5432/neondb"),
        !rendered.exists(_.contains("alice")),
        !rendered.exists(_.contains("hunter2"))
      )
    },
    test("a JDBC URL's address carries none of its query parameters, credentials included") {
      val rendered =
        addressOf("jdbc:postgresql://localhost:5432/ccas?user=alice&password=hunter2&sslmode=disable").map(_.render)
      assertTrue(rendered.contains("localhost:5432/ccas"))
    },
    test("the address shows a port only where the URL gives one") {
      assertTrue(addressOf("postgresql://u:p@ep-x.neon.tech/neondb").map(_.render).contains("ep-x.neon.tech/neondb"))
    },
    test("a host-less JDBC URL has no address, even with credentials in its userinfo") {
      // Its userinfo is lifted out first, so a password of `12/34` can't read as host `alice`, port 12.
      assertTrue(
        addressOf("jdbc:postgresql:///ccas").isEmpty,
        addressOf("jdbc:postgresql://alice:hunter2@/ccas").isEmpty,
        addressOf("jdbc:postgresql://alice:12/34@/ccas").isEmpty
      )
    },
    test("a non-Postgres JDBC URL has no address") {
      assertTrue(addressOf("jdbc:h2:mem:test").isEmpty, addressOf("jdbc:mysql://host:3306/db").isEmpty)
    },
    test("a URL whose host part is not a host has no address, rather than a fragment of a password") {
      // An unescaped '/' then '?' in a password end the authority early, leaving `alice:hun` as the host.
      assertTrue(addressOf("postgresql://alice:hun/ter?2@host/db").isEmpty)
    },
    test("localhost, 127.x and ::1 are loopback; a remote or multi-host address is not") {
      def loopback(hostPort: String) = DatabaseAddress(hostPort, "/ccas").isLoopback
      assertTrue(
        loopback("localhost:5432"),
        loopback("LOCALHOST"),
        loopback("127.0.0.1"),
        loopback("127.1.2.3:5433"),
        loopback("[::1]:5432"),
        loopback("[0:0:0:0:0:0:0:1]"),
        !loopback("ep-x.neon.tech"),
        !loopback("127.example.com"),
        !loopback("192.168.1.10:5432"),
        !loopback("localhost:5432,ep-x.neon.tech:5432")
      )
    },
    // `server down` decides whether to ask from what the server reports, so the two must agree on "loopback".
    test("a rendered address reads back as the address that rendered it") {
      val addresses = List(
        DatabaseAddress("ep-x.neon.tech:5432", "/neondb"),
        DatabaseAddress("[::1]:5432", "/ccas"),
        DatabaseAddress("localhost", "")
      )
      assertTrue(
        addresses.forall(address => DatabaseAddress.fromRendered(address.render).contains(address)),
        DatabaseAddress.fromRendered("").isEmpty,
        DatabaseAddress.fromRendered("/ccas").isEmpty
      )
    }
  )

  // The premise of the boot prompt: what it resolves before the pool exists is where the pool then connects.
  private def testConfiguredAddressIsLiveAddress = test("the configured address is the one a live client connects to") {
    for {
      config     <- TestDatabases.configured
      configured <- ZIO.fromEither(PostgresClient.configuredAddress(config)).mapError(new IllegalArgumentException(_))
      live       <- ZIO.serviceWith[PostgresClient](_.addressOption)
    } yield assertTrue(configured.isDefined, configured == live, configured.exists(_.render.endsWith("/ccas_test")))
  }

  private def testIsHikariDataSource = test("underlying DataSource is HikariDataSource") {
    for {
      pgClient <- ZIO.service[PostgresClient]
    } yield assertTrue(pgClient.dataSource.isInstanceOf[HikariDataSource])
  }

  private def testPoolConfigApplied = test("pool config is applied from application.conf") {
    for {
      pgClient <- ZIO.service[PostgresClient]
      hikariDs = pgClient.dataSource.asInstanceOf[HikariDataSource]
    } yield assertTrue(
      hikariDs.getMaximumPoolSize == 3,
      hikariDs.getMinimumIdle == 1,
      hikariDs.getConnectionTimeout == 30000L
    )
  }

  private def testConnectionFunctional = test("connections are functional") {
    for {
      pgClient <- ZIO.service[PostgresClient]
      result <- ZIO.scoped {
        for {
          conn <- ZIO.fromAutoCloseable(ZIO.attemptBlocking(pgClient.dataSource.getConnection))
          stmt <- ZIO.fromAutoCloseable(ZIO.attemptBlocking(conn.createStatement()))
          value <- ZIO.attemptBlocking {
            val rs = stmt.executeQuery("SELECT 1")
            rs.next()
            rs.getInt(1)
          }
        } yield value
      }
    } yield assertTrue(result == 1)
  }

  private def testSchemaOverride = test("FreshSchemaLayer creates schema") {
    for {
      pgClient <- ZIO.service[PostgresClient]
      exists <- ZIO.scoped {
        for {
          conn <- ZIO.fromAutoCloseable(ZIO.attemptBlocking(pgClient.dataSource.getConnection))
          stmt <- ZIO.fromAutoCloseable(ZIO.attemptBlocking(conn.createStatement()))
          found <- ZIO.attemptBlocking {
            val rs = stmt.executeQuery(
              "SELECT 1 FROM information_schema.schemata WHERE schema_name = 'test_dsl'"
            )
            rs.next()
          }
        } yield found
      }
    } yield assertTrue(exists)
  }

  private def testPoolClosesOnScopeExit = test("pool closes on scope exit") {
    for {
      hikariDs <- ZIO.scoped {
        for {
          xa <- (Settings.live >>> PostgresClient.live(schema = Some("test_dsl_close"))).build
          ds = xa.get[PostgresClient].dataSource.asInstanceOf[HikariDataSource]
        } yield ds
      }
    } yield assertTrue(hikariDs.isClosed)
  }

  // #92 e2e: the prod DB_* path with DB_SCHEMA unset must build the pool. With no schema set, Hikari leaves getSchema
  // null (PG falls back to the connection's default search_path). Builds its own pool, not the shared FreshSchemaLayer.
  private def testMakeBuildsWithoutSchema =
    test("make builds the pool from the DatabaseConfig it is given, and sets no schema when it names none") {
      ZIO.scoped {
        for {
          config <- TestDatabases.configured
          client <- PostgresClient.make(
            config.copy(dataSource = config.dataSource.copy(currentSchema = None)),
            schema = None,
            onInit = ZIO.unit
          )
          hikariDs = client.dataSource.asInstanceOf[HikariDataSource]
        } yield assertTrue(hikariDs.getSchema == null, client.maxPoolSizeOption.contains(config.pool.maximumPoolSize))
      }
    }

  private def testInvalidSchemaRejected = test("invalid schema name is rejected") {
    for {
      result <- ZIO.scoped {
        FreshSchemaLayer("DROP TABLE").build
      }.either
    } yield assertTrue(
      result.left.exists(_.isInstanceOf[IllegalArgumentException])
    )
  }
}
