package ccas.cli

import zio.IO
import zio.cli.CommandDirective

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

  /** The help screen the line shows; `None` if it shows none. */
  def help(defaultServer: String, args: List[String]): IO[Exception, Option[String]] = {
    val command = CliCommand.command(defaultServer)
    CommandLine
      .check(command, args)
      .mapError(new IllegalArgumentException(_))
      .flatMap(HelpScreen.requested(command, _))
  }
}
