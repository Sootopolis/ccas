package ccas.api.misc.enums

import zio.json.{jsonHint, jsonHintNames, JsonDecoder, SnakeCase}

import ccas.utils.sql.EnumSql

// A value an enum doesn't know can fail the whole response, so decode a field as an enum only where something reads it:
// docs/chess-com-api.md, "Enum fields are not spelt alike".

// Not associated with the Chess.com public api.
enum GameResult(val score: Double) {
  case Win  extends GameResult(1.0)
  case Draw extends GameResult(0.5)
  case Loss extends GameResult(0.0)

  /** [[score]] doubled, so a match's points stay whole. */
  def scoreX2: Int = (score * 2).toInt
}

// Chess.com runs multi-word values together, so a multi-word case needs a hint.
@jsonHintNames(SnakeCase)
enum GameResultDetail(val category: Option[GameResult]) derives JsonDecoder {

  /** Whether the side scored at all: false for a game nobody finished, which counts as neither played nor finished. */
  def scored: Boolean = category.isDefined

  case Win                                                  extends GameResultDetail(Some(GameResult.Win))
  case Stalemate                                            extends GameResultDetail(Some(GameResult.Draw))
  case Agreed                                               extends GameResultDetail(Some(GameResult.Draw))
  case Repetition                                           extends GameResultDetail(Some(GameResult.Draw))
  @jsonHint("50move") case FiftyMove                        extends GameResultDetail(Some(GameResult.Draw))
  case Insufficient                                         extends GameResultDetail(Some(GameResult.Draw))
  @jsonHint("timevsinsufficient") case TimeVsInsufficient   extends GameResultDetail(Some(GameResult.Draw))
  case Checkmated                                           extends GameResultDetail(Some(GameResult.Loss))
  case Resigned                                             extends GameResultDetail(Some(GameResult.Loss))
  case Timeout                                              extends GameResultDetail(Some(GameResult.Loss))
  case Lose                                                 extends GameResultDetail(Some(GameResult.Loss))
  case Abandoned                                            extends GameResultDetail(Some(GameResult.Loss))
  @jsonHint("kingofthehill") case KingOfTheHill             extends GameResultDetail(Some(GameResult.Loss))
  @jsonHint("threecheck") case ThreeCheck                   extends GameResultDetail(Some(GameResult.Loss))
  @jsonHint("bughousepartnerlose") case BughousePartnerLose extends GameResultDetail(Some(GameResult.Loss))
  // Both sides of a double forfeit, which archives began listing in November 2026 (docs/chess-com-api.md).
  case Aborted extends GameResultDetail(None)
}

object GameResultDetail extends EnumSql[GameResultDetail]

@jsonHintNames(SnakeCase)
enum ClubMatchStatus derives JsonDecoder {
  case Finished
  case InProgress
  case Registration
  case Aborted
}

object ClubMatchStatus extends EnumSql[ClubMatchStatus]

enum PlayerStatusCategory {
  case Active
  case Closed
  case Fairplay
  case Abuse
  case Unknown
}

object PlayerStatusCategory extends EnumSql[PlayerStatusCategory]

@jsonHintNames(SnakeCase)
enum PlayerStatus(val category: PlayerStatusCategory) derives JsonDecoder {
  case Basic                                             extends PlayerStatus(PlayerStatusCategory.Active)
  case Premium                                           extends PlayerStatus(PlayerStatusCategory.Active)
  case Mod                                               extends PlayerStatus(PlayerStatusCategory.Active)
  case Staff                                             extends PlayerStatus(PlayerStatusCategory.Active)
  case Closed                                            extends PlayerStatus(PlayerStatusCategory.Closed)
  @jsonHint("closed:fair_play_violations") case Fairplay extends PlayerStatus(PlayerStatusCategory.Fairplay)
  @jsonHint("closed:abuse") case Abuse                   extends PlayerStatus(PlayerStatusCategory.Abuse)
}

@jsonHintNames(SnakeCase)
enum TimeClass(val isDaily: Boolean) derives JsonDecoder {
  case Daily     extends TimeClass(true)
  case Rapid     extends TimeClass(false)
  case Standard  extends TimeClass(false)
  case Blitz     extends TimeClass(false)
  case Lightning extends TimeClass(false)
  case Bullet    extends TimeClass(false)
}

object TimeClass extends EnumSql[TimeClass]

enum Title derives JsonDecoder {
  case GM
  case IM
  case FM
  case CM
  case NM
  case WGM
  case WIM
  case WFM
  case WCM
  case WNM
  case M
}

object Title extends EnumSql[Title]

enum BoardGameWinner {
  case Team1, Team2, Draw

  /** The game's result for team 1. */
  def team1Result: GameResult = this match {
    case Team1 => GameResult.Win
    case Team2 => GameResult.Loss
    case Draw  => GameResult.Draw
  }
}

object BoardGameWinner extends EnumSql[BoardGameWinner]
