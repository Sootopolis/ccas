package ccas.cli

import zio.IO
import zio.cli.{BuiltInOption, CommandDirective}

/** Parses a command line as `Main.runLine` does: [[CommandLine]] first, then zio-cli, whose `CliApp.run` puts the top
  * command's own name before the arguments.
  */
object ParsedLine {

  def directive(defaultServer: String, args: List[String]): IO[Exception, CommandDirective[CliCommand]] = {
    val command = CliCommand.command(defaultServer)
    CommandLine
      .check(command, args)
      .mapError(new IllegalArgumentException(_))
      .flatMap { checked =>
        command.parse("ccas" :: checked, CliCommand.config).mapError { e =>
          new IllegalArgumentException(e.error.toString)
        }
      }
  }

  /** The command the line runs; `None` for a built-in such as `--help`, or if zio-cli left a word unread. */
  def command(defaultServer: String, args: List[String]): IO[Exception, Option[CliCommand]] =
    directive(defaultServer, args).map {
      case CommandDirective.UserDefined(Nil, cmd) => Some(cmd)
      case _                                      => None
    }

  /** The help the line shows, without colours; `None` if it shows none. */
  def help(defaultServer: String, args: List[String]): IO[Exception, Option[String]] =
    directive(defaultServer, args).map {
      case CommandDirective.BuiltIn(BuiltInOption.ShowHelp(_, doc)) => Some(doc.toPlaintext(200, color = false))
      case _                                                        => None
    }
}
