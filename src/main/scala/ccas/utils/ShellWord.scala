package ccas.utils

/** Free text as one word of a command an operator can paste. */
object ShellWord {

  /** `value` unchanged when a shell would read it as one word, else single-quoted, as POSIX shells read it. */
  def quote(value: String): String =
    if (value.matches("[A-Za-z0-9._:/-]+")) { value }
    else { "'" + value.replace("'", "'\\''") + "'" }
}
