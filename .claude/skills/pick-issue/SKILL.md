---
name: pick-issue
description: Survey the repo's open GitHub issues and propose one to work on, recapping each candidate in plain terms. Use when the user asks "pick an issue", "what should we work on next", "what's outstanding", or asks to be reminded what an open issue is about.
---

# Pick an issue to work on

The user does not remember the issue bodies, and neither do you. A number and a title are not a recap — read the issue, then say what it is about in the terms an operator would notice.

## 1. List

```
gh issue list --repo Sootopolis/ccas --state open --limit 200 --json number,title,labels \
  --template '{{range .}}#{{.number}} | {{.title}} | {{range .labels}}{{.name}}, {{end}}{{"\n"}}{{end}}'
```

Do not add `comments` to the `--json` set: the payload is ~85KB of comment bodies and buys nothing at this stage.

## 2. Shortlist

Four to six, spanning different shapes of work — a small self-contained bug, something operator-facing the user has hit themselves, and at most one decision-only issue (labelled `pending-decision` or `decision:*`; those are near-zero code and need the user's judgement, so they are cheap to close but are not really work).

Run `python3 -B scripts/hotspots.py`. A candidate whose fix lands in one of its top five files says so in its recap: work there tends to need a plan, and may be the moment to restructure the file. Where the top file has no open issue to restructure it, offer drafting one. While trial #640 is open, post this run's data point there.

Skip anything labelled `blocked`, epics, and issues gated on another open issue (#60 waits on #110 + #111).

Add any follow-up in memory whose date has passed, such as a re-measure to post to an issue, recapped beside the issues: nothing else surfaces it. Likewise any issue labelled `trial` whose end has come, by the date its body names or by its comments reaching the count of data points it names: recap it as a decision, with its data so far.

## 3. Read the issues

`gh issue view <n> --repo Sootopolis/ccas --json title,body,comments` for every shortlisted issue. Never recap from the title. A later comment can replace the body's fix (#426), so recap the issue's latest state.

## 4. Recap

Two to four sentences each:

- what breaks or is missing, described as a symptom rather than a component
- what it costs today — the reason it is worth doing at all
- the fix in one sentence, **plus its hidden cost** where there is one: a schema change needs a hand-written `ALTER` against every existing database, a CLI tree change needs `completions/ccas.bash` regenerated, some areas need an ADR read first
- **plan first, or straight in**: straight in only when the fix is one obvious change, with no design choice and none of the areas CLAUDE.md's Workflow names
- **effort**: the level its plan calls for, and the build's where that is lower (CLAUDE.md, Workflow, Effort)

Mention a label only where it changes the work: `pending-decision` means the deliverable is the user's call, not code.

## 5. Recommend, then ask

Recommend one with the reason in a clause (self-contained, no migration, they hit it last week). Then ask both questions in one `AskUserQuestion` call, so each answer is one keystroke and both come back in the same turn:

- which issue: the tool takes four options, so offer the four strongest; "Other" still reaches the rest
- whether to plan first: "As recapped" (recommended), "Plan first", "Straight in". For an issue picked through "Other" that the recap did not cover, "As recapped" means plan first.

Wait — do not start work on the recommendation before the answers come back.

## After the pick

First the effort check (CLAUDE.md, Workflow): if the level recommended for the picked issue differs from `$CLAUDE_EFFORT`, stop there. Before planning or editing, fetch the selected issue and its full comment history again. Reconcile any changed scope, dependencies, or completed work with the shortlist recap; the recap is not the working brief. Then read whatever the issue names — the ADRs in particular — before editing `ccas.utils.client`, the cache tables, or the CLI command tree. Plan or build, as answered, and follow CLAUDE.md's Workflow from there. Design thinking that comes out of the work belongs back in the issue, not only in the chat.
