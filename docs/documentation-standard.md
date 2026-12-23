# Documentation standard

How CCAS decides *where* a piece of knowledge lives, and *how much* of it to write there. Without rules, comments grew ten times faster than the code, and the same fact sat in three places, each maintained separately ([Baseline](#baseline-august-2026)).

## 1. One fact, one home

Route by the question the reader is asking. Every fact has exactly one home; everywhere else links to it.

| Reader's question | Home | Rots when |
| --- | --- | --- |
| How do I call this? | Scaladoc on the member | the signature changes |
| Why is *this line* strange? | `//` at the line | the line changes |
| Why did we pick X over Y? | `docs/adr/NNNN-slug.md` | never — but see currency, below |
| How do I install / run / configure it? | `README.md` | the feature changes |
| How do I run it on Neon, and back it up? | `docs/neon.md` | Neon or the pool changes |
| How do I set up a clone to work on the code? | `CONTRIBUTING.md` | the toolchain changes |
| What is each part, and how do they connect? | `docs/architecture.md` | the structure changes |
| What does this behaviour guarantee? | the test name and its assertions | the behaviour changes |
| What must a contributor or agent never do here? | `CLAUDE.md` | rarely |
| What must they never do in this kind of file? | `.claude/rules/<topic>.md`, scoped by its `paths:` header | the files it covers move |
| How does an agent carry out a recurring procedure here? | `.claude/skills/<name>/SKILL.md` | the procedure changes |
| How does Chess.com's API actually behave? | [`docs/chess-com-api.md`](chess-com-api.md) | Chess.com changes, or an observation proves wrong |
| What is the exact value of a version / default / limit? | the code that defines it | — |

The split follows [Diátaxis](https://diataxis.fr/): reference, how-to and explanation have different lifetimes, so don't mix them in one document. Decision records use [Nygard's lightweight ADR format](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions).

**`CLAUDE.md` or `.claude/rules/`?** Claude Code loads a rules file only when Claude reads, writes or edits a file it covers ([path-specific rules](https://code.claude.com/docs/en/memory#path-specific-rules)). So a rule goes there only when it matters solely while such a file is open. One needed at design time, such as no `ChessComClient` call inside `withTransaction`, or for a command run alone, such as never committing on `wip`, stays in `CLAUDE.md`.

**Never write the same fact twice.** A rationale worth a paragraph is worth an ADR, and the code then carries a pointer, not a copy:

```scala
// Attempt budget == total budget, deliberately. See docs/adr/0009-bound-every-body-store-operation.md (#222).
```

**Only an ADR is a safe unqualified pointer target.** It keeps the decision its title names: a reversal gets a new ADR, and an amendment in place must leave the title true ([`adr/README.md`](adr/README.md)). Everything else moves, so a pointer into `README.md`, `docs/architecture.md` or `docs/chess-com-api.md` names the section it means, and a reader can tell when the target is gone.

**A superseded ADR still resolves, and still reads as a decision.** So:

- its status line links forward to its successor, and the successor links back
- a citation of it from code, or from a doc outside `docs/adr/`, says on the citing line that it is superseded

## 2. Never restate a machine-readable fact

Versions, defaults, pool sizes, schema, CLI flags and config keys are already written down in a file the build reads. Point at the definition: a prose copy is wrong by the next change, and nothing says so. `README.md` and `CLAUDE.md` once both gave Scala and sbt versions that the build files had moved past.

## 3. The subtractive test

Before writing a comment, and again when reviewing one: **delete it and ask what the reader has lost.** "Nothing, the signature says it" means it was carrying nothing.

## 4. Let Scala say it

The compiler checks the code's account of itself and nobody checks prose, so **restating a checked fact turns it into an unchecked one.** A comment listing a `sealed trait`'s variants survives a fourth being added.

Before writing a sentence, check whether the language already carries it:

| The code already says | So don't write |
| --- | --- |
| `sealed trait` + its cases | a prose list of the variants |
| `Option[A]` | "returns `None` when absent" |
| `URIO` / `IO[E, A]` | "cannot fail" / "fails with `E`" |
| an opaque type's `validateRaw` | the constraint, restated |
| `private[ccas]` | "internal, not for callers" |
| a default argument | what the default is |
| `given` / `using` | what is supplied, and from where |
| named arguments | a comment labelling the arguments |
| a for-comprehension | a step-by-step narration of the steps |
| `@Table` / `derives DbCodec` | the column mapping |
| an exhaustive `match` | an enumeration of the cases |
| the method name, when precise | the method name, as a sentence |

Watch long headers most: that is where a paragraph re-narrates the members below it. A declaration that needs no comment is the success case, not a gap.

## 5. What a comment is for

A comment adds what the code lacks: precision below it, or intuition above it.

Write:

- non-obvious **why**: a constraint, a measured result, a bug the shape of the code prevents
- an invariant a caller must uphold, on the member that requires it
- a pointer to the ADR or issue that holds the full story

Do not write:

- **restatements** — see §4
- **worked examples** — they belong in tests, where they are executed and cannot drift
- **speculation** — a future plan goes in an issue, where it can be closed
- **history** — "used to", "was reverted", a commit hash. Git and the ADR hold this. The one exception is a regression test, whose reason to exist is the bug: keep it to two lines and name the issue
- **implementation detail in an interface comment** — a caller needs the contract, not the analysis behind it

**A comment about a member is scaladoc, whatever the member's visibility**, since an IDE shows `/** */` on hover but never `//`. Keep `//` for a line inside a body. Older `//` member comments predate this rule: convert one in code you are already changing, not in a sweep.

## 6. Budgets

A comment over budget means the knowledge belongs somewhere else. Move it to an ADR, or, where it earns its place beside the code, write it in full; past §9's ceilings, that takes a waiver (§10). Never squeeze it to fit: a comment a reader must parse twice counts as over budget.

| Form | Budget | Over budget → |
| --- | --- | --- |
| `//` inline comment | 3 lines | extract a named method, or write an ADR |
| Scaladoc on a member | 10 lines | ADR + one-line pointer |
| Scaladoc on a class / object | 15 lines | ADR, or a `docs/` explanation page |
| `CLAUDE.md` | 2,500 words | move to `docs/`, link from `CLAUDE.md` |
| a `.claude/rules/` file | 750 words | split it by path, or move what is not a rule to `docs/` |
| ADR | 1,200 words | check whether it is really several decisions |

A comment's budget counts every line, delimiters included. `@param` / `@return` lines and their continuations don't count, provided each is one line per field with no prose beyond it. The exemption is for that shape, never for a kind of class such as a "DTO".

`CLAUDE.md` is loaded into every session, and long instruction files are followed less well ([Claude Code best practices](https://code.claude.com/docs/en/best-practices)). So it holds build commands, conventions a linter cannot enforce, and links; it is not an architecture manual. A rules file costs only the sessions that open a file it covers, so it has a budget of its own.

## 7. References are the compression mechanism

`(#222)` is what lets a comment stop at one line. It may replace an explanation only when the target holds that explanation, so **write the ADR or the issue body before trimming the comment that cites it.** The checker confirms that a target exists, not that it says anything, so this is for review to catch.

## 8. Markdown files

**Prose is never hard-wrapped.** One paragraph is one line, in every `.md` here and in commit messages, issue and PR bodies: editors and GitHub wrap for display, and a fixed column makes every edit's diff show the rewrapped lines around it. Tables, fenced code and list markers keep their own line structure. Unwrap a hard-wrapped paragraph you edit, but do not reflow a file you are not otherwise changing. Nothing enforces this.

**`docs/` holds only finished things.** A backlog goes in the tracker, where it can be closed.

**[`chess-com-api.md`](chess-com-api.md) is reference, not decision**: dated, sourced observations of a system we do not control. Edit an entry in place when Chess.com changes or the entry proves wrong.

**Date an ADR's status line from git**, with `git log -S<symbol> --reverse --date=short` on the symbol the decision introduced, never from memory or an issue number.

## 9. Enforcement

`python3 scripts/check-docs.py` runs from `.githooks/pre-push` (enable per clone with `git config core.hooksPath .githooks`) and as CI's `docs` job, which also catches a push that bypassed the hook. Its tests, `scripts/test_check_docs.py`, run in the same two places.

1. **Comment-block length** — a block comment over 15 lines, or a run of `//` lines over 8, fails.
2. **Instruction-file size** — `CLAUDE.md`, or a `.claude/rules/` file, over its §6 budget fails.
3. **Pointer resolution** — a markdown link to a missing file or heading, or a `docs/...` path cited from Scala that does not resolve, fails. So does a `.claude/rules/` file whose header is not a `paths:` list of double-quoted patterns, one per line and without braces, or holds a pattern that matches no file: Claude Code would load the rule in every session, or never. Link only to a plain `#` heading: the check knows no underlined heading, HTML anchor or `_emphasis_`. A code fence that never closes fails too, since it hides the links after it.
4. **ADR currency** — a superseded ADR with no forward link fails, as does a citation of one, from code or from a doc outside `docs/adr/`, that does not say it is superseded.

Rules 1 and 2 are judgement calls; 3 and 4 are correctness. Only rule 1 takes an inline waiver (§10). Rule 2's budgets are changed deliberately, here and in the script.

**Rule 1 is looser than §6 on purpose.** A regex cannot tell a member's scaladoc from a class's, or judge whether five lines of `//` earn their place. A green check means "this comment is not an essay", not "this comment is the right length"; the rest of this document is for review.

## 10. Keeping this from becoming ritual

**Nothing here outranks the work.** If following a rule would make a change worse, the rule is wrong for that case: waive it, say why, and move on. Do not contort code to satisfy this document, and do not block a change on a documentation rule that a review could settle later.

**Judgement rules are waivable; correctness rules are not.** To waive the length ceiling, put this anywhere inside the block:

```scala
* docs-standard: allow long-block -- the 30 codec cases have to be listed in one place
```

The reason is mandatory. A marker that does not parse, or names a rule that is not waivable, fails rather than passing quietly. Never reach for `--no-verify`, which skips the test suite too.

**Waivers are the evidence, not the leak.** `python3 scripts/check-docs.py --report` prints the review agenda: open violations, measurements against the [Baseline](#baseline-august-2026), ADRs over budget, and every waiver with its reason. **Five waivers on one rule is the threshold:** the rule is then wrong, not the code, so change the number or delete the rule rather than adding a sixth.

**The default action of a review is deletion**, because adding a rule feels like diligence and removing one feels like giving up. A gate that stops nothing on a clean tree is doing its job, so silence is no evidence against it: delete a gate when its waivers reach five, or when what it guards is gone. Delete a review rule when reviews keep overriding it, or when a tool now enforces it.

## 11. When to revisit this

Run `--report` when the question comes up, not on a calendar. The signal to watch for is the one that produced this document: **compliance high, consumption zero**, comments written conscientiously and read by nobody, because finding the relevant paragraph cost more than re-deriving it from the code. Volume is only the symptom.

## Baseline (August 2026)

Measured once, when this document was written, as evidence for the rules. Re-measure before citing.

- Comments were 16% of the lines in `src/main`, up from 1% in March 2026: they had grown roughly ten times faster than the code.
- Of 1,847 comment blocks, the 78 of 10 lines or more held 23% of all comment lines: the problem was concentrated, not diffuse.
- 88% of `//` blocks were within §6's budget of 3 lines; 99% were within §9's ceiling of 8.
- The same rationale, such as the `BodyStore` attempt-budget fix, sat in three places each: source scaladoc, a test comment and `CLAUDE.md`.
