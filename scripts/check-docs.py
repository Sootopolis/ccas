#!/usr/bin/env python3
"""Enforce the mechanical rules in docs/documentation-standard.md.

Two kinds of rule, and they are treated differently on purpose.

*Judgement* rules are the length ceilings. A regex cannot tell a member scaladoc from
a class one, nor judge whether five lines of `//` earn their place, so these catch
essays rather than measuring quality -- and they are WAIVABLE. Put

    docs-standard: allow long-block -- <reason>

anywhere inside the block. The waiver is honoured and counted; `--report` lists them.
A rule waived often is a rule that is wrong, and that is the point: the waivers are
the evidence the next review runs on, so nobody has to argue from taste.

*Correctness* rules are pointer resolution, a link's heading included, and ADR currency.
A broken pointer is never a judgement call, so those are NOT waivable and no marker
suppresses them.

Run with --report for the review agenda: live measurements against the standard's
Baseline, the ADRs over their review budget, and every waiver with its reason.
"""
import glob, os, re, sys

MAX_LINE_BLOCK = 8       # consecutive `//` lines
MAX_DOC_BLOCK = 15       # scaladoc / block comment
MAX_CLAUDE_WORDS = 2500  # section 6
MAX_RULE_WORDS = 750     # section 6, for each file under .claude/rules/
MAX_ADR_WORDS = 1200     # section 6; a review number, which --report shows and nothing enforces
RULES_DIR = os.path.join('.', '.claude', 'rules')
RULE_PATTERN = re.compile(r'\s*-\s+"([^"]+)"(?:\s+#.*)?')   # one `paths:` entry, double-quoted
SKIP_DIRS = {'.git', 'target', '.bloop', '.metals', '.idea', 'out', 'logs'}
LINK = re.compile(r'\[[^\]]*\]\(([^)#\s]*)(?:#([^)\s]*))?(?:\s+"[^"]*")?\)')   # (file, heading anchor)
# (list bullets, marker, info string). A fence can open on a list item's line; ```x``` in prose is no fence.
FENCE = re.compile(r'[\s>]*((?:(?:[-*+]|\d+[.)])\s+)*)(`{3,}(?=[^`]*$)|~{3,})(.*)')
HEADING = re.compile(r' {0,3}#{1,6}\s+(.*?)(?:\s+#+)?\s*')
DOC_PATH = re.compile(r'docs/[A-Za-z0-9._/-]+\.md')
ADR_DIR = os.path.join('.', 'docs', 'adr')
ADR_FILE = re.compile(r'\b(\d{4}-[A-Za-z0-9-]+\.md)')
# The status line marks a DEAD decision with the past participle; "Supersedes" on a live ADR's
# status must not match it. A citing line may use any form of the word.
STATUS_DEAD = re.compile(r'\bsuperseded\b', re.I)
CITE_MARKER = re.compile(r'supersed', re.I)
# Waivers apply to judgement rules only. The reason is mandatory: an unexplained waiver
# is indistinguishable from a bypass, and carries no evidence into the next review.
WAIVER = re.compile(r'docs-standard:\s*allow\s+([a-z-]+)\s*(?:--|—)\s*(\S.*?)\s*$')
MARKER = re.compile(r'docs-standard:')          # a marker that may or may not parse
WAIVABLE = {'long-block'}                        # inline-waivable rules, by name
WAIVER_THRESHOLD = 5                             # section 10: at this many, the rule is wrong

failures = []
waivers = []      # (rule, path, line, reason)


def walk(ext):
    for root, dirs, files in os.walk('.'):
        dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
        for fn in sorted(files):
            if fn.endswith(ext):
                yield os.path.join(root, fn)


def check_blocks():
    for path in walk('.scala'):
        lines = open(path).read().split('\n')
        start, buf = None, []
        for i, line in enumerate(lines):
            if line.strip().startswith(('//', '/*', '*')):
                if start is None:
                    start = i + 1
                buf.append(line)
            else:
                flush(path, start, buf)
                start, buf = None, []
        flush(path, start, buf)


def flush(path, start, buf):
    """Measure one block, discounting the per-field reference lines it may carry."""
    if start is None:
        return
    waived = next((WAIVER.search(b) for b in buf if WAIVER.search(b)), None)
    marker = any(MARKER.search(b) for b in buf)
    line_comment = all(b.strip().startswith('//') for b in buf)
    ceiling = MAX_LINE_BLOCK if line_comment else MAX_DOC_BLOCK
    # Drop `@param x ...` / `@return ...` and their wrapped continuation lines: only
    # the surrounding prose counts, so one tag cannot exempt an essay.
    prose, in_tag = [], False
    for b in buf:
        body = b.strip().lstrip('*').lstrip('/').strip()
        if body.startswith(('@param', '@return', '@throws', '@tparam')):
            in_tag = True
            continue
        if in_tag and body and not body.startswith('@'):
            continue          # continuation of the tag above
        in_tag = False
        prose.append(b)
    if len(prose) <= ceiling:
        return
    if waived and waived.group(1) in WAIVABLE:
        waivers.append((waived.group(1), path, start, waived.group(2)))
        return
    if marker:
        # A marker that did not take is worse than none: the author believes the block is waived.
        named = waived.group(1) if waived else None
        detail = (f'unknown rule "{named}"' if named
                  else 'unparseable marker (expected: docs-standard: allow <rule> -- <reason>)')
        failures.append(f'{path}:{start}: waiver not applied — {detail}. '
                        f'Waivable rules: {", ".join(sorted(WAIVABLE))}.')
        return
    kind = 'line-comment block' if line_comment else 'comment block'
    failures.append(f'{path}:{start}: {kind} is {len(prose)} lines (max {ceiling}). '
                    f'Move the rationale to docs/adr/, leave a pointer, or waive it inline with '
                    f'"docs-standard: allow long-block -- <reason>" if the ceiling is wrong here.')


def unfenced_lines(path):
    """A Markdown file's lines outside its code fences, where `# x` is a comment and a link is an example, and
    the number of the line opening a fence that never closes, or None."""
    lines, fence, opened = [], None, None
    for n, line in enumerate(open(path).read().split('\n'), 1):
        bullets, marker, info = m.groups() if (m := FENCE.match(line)) else ('', '', '')
        if fence is None and marker:
            fence, opened = marker, n
        elif fence is None:
            lines.append(line)
        elif marker.startswith(fence) and not bullets and not info.strip():   # as long as the opener, and bare
            fence, opened = None, None
    return lines, opened


def heading_anchors(path):
    """The anchors GitHub gives a file's headings: the text without its markup, lower case, punctuation dropped,
    spaces as hyphens, and `-1`, `-2`... on a repeat."""
    anchors, seen = set(), {}
    for heading in filter(None, map(HEADING.fullmatch, unfenced_lines(path)[0])):
        text = re.sub(r'\[([^\]]*)\]\([^)]*\)', r'\1', heading.group(1))
        slug = re.sub(r'[^\w\- ]', '', text.lower()).replace(' ', '-')
        n = seen.get(slug, 0)
        seen[slug] = n + 1
        anchors.add(f'{slug}-{n}' if n else slug)
    return anchors


def check_pointers():
    for path in walk('.md'):
        root = os.path.dirname(path)
        lines, unclosed = unfenced_lines(path)
        if unclosed:
            failures.append(f'{path}:{unclosed}: this code fence never closes, so no link after it is checked.')
        text = re.sub(r'`[^`\n]*`', '', '\n'.join(lines))   # ignore inline code spans
        for m in LINK.finditer(text):
            target, anchor = m.groups()
            if target.startswith(('http://', 'https://', 'mailto:')):
                continue
            linked = os.path.normpath(os.path.join(root, target)) if target else path
            if not os.path.exists(linked):
                failures.append(f'{path}: unresolved link -> {target}')
            elif anchor and linked.endswith('.md') and anchor not in heading_anchors(linked):
                failures.append(f'{path}: no such heading -> {target}#{anchor}')
    for path in walk('.scala'):
        for m in DOC_PATH.finditer(open(path).read()):
            if not os.path.exists(m.group(0)):
                failures.append(f'{path}: unresolved doc pointer -> {m.group(0)}')


def rule_files():
    for root, dirs, files in os.walk(RULES_DIR):
        dirs.sort()
        for fn in sorted(files):
            if fn.endswith('.md'):
                yield os.path.join(root, fn)


def adr_files():
    for fn in sorted(os.listdir(ADR_DIR)) if os.path.isdir(ADR_DIR) else []:
        if ADR_FILE.fullmatch(fn):
            yield os.path.join(ADR_DIR, fn)


def word_count(path):
    return len(open(path).read().split())


def check_instruction_size():
    budgets = [('CLAUDE.md', MAX_CLAUDE_WORDS, 'Move architecture prose to docs/ and link to it.')] \
        if os.path.exists('CLAUDE.md') else []
    budgets += [(p, MAX_RULE_WORDS, 'Split it by path, or move what is not a rule to docs/ and link to it.')
                for p in rule_files()]
    for path, budget, advice in budgets:
        words = word_count(path)
        if words > budget:
            failures.append(f'{path}: {words} words (max {budget}). {advice}')


def matches_a_file(pattern):
    """A file, not any match: `missing/**` yields `missing/` even when it does not exist. Build output is skipped
    because CI's fresh checkout has none, so a pattern alive only under target/ must fail here too."""
    return any(os.path.isfile(p) and not SKIP_DIRS.intersection(p.split(os.sep))
               for p in glob.iglob(pattern, recursive=True))


def check_rule_paths():
    """A rule's header fails silently both ways: YAML that does not parse makes Claude Code load the rule in
    every session, and a pattern that matches nothing means it never loads. So the header must be a `paths:`
    list of double-quoted patterns (unquoted, a leading `*` starts a YAML alias), each matching a file."""
    for path in rule_files():
        lines = [l.rstrip() for l in open(path).read().split('\n')]
        header = lines[1:lines.index('---', 1)] if lines[0] == '---' and '---' in lines[1:] else []
        header = [h for h in header if h and not h.lstrip().startswith('#')]   # YAML blank and comment lines
        entries = [RULE_PATTERN.fullmatch(h) for h in header[1:]]
        if header[:1] != ['paths:'] or not entries or not all(entries):
            unscoped = '' if header[:1] == ['paths:'] else \
                ' A rule without `paths:` loads in every session: put it in CLAUDE.md.'
            failures.append(f'{path}: the header must be a `paths:` list, one double-quoted '
                            f'pattern per line.{unscoped}')
            continue
        for pattern in (e.group(1) for e in entries):
            if '{' in pattern:
                failures.append(f'{path}: "{pattern}" — write one pattern per line; '
                                f'this check does not expand braces.')
            elif not matches_a_file(pattern):
                failures.append(f'{path}: "{pattern}" matches no file, so the rule never loads.')


def status_line(path):
    """The ADR's `**Status:**` paragraph — to the first blank line, since a status that explains a
    supersession often wraps past one continuation and the forward link can be on any of them."""
    lines = open(path).read().split('\n')
    for i, l in enumerate(lines):
        if l.startswith('**Status:**'):
            para = []
            for nxt in lines[i:]:
                if not nxt.strip():
                    break
                para.append(nxt)
            return ' '.join(para)
    return ''


def check_adr_currency():
    """Permanence is not currency: a superseded ADR still resolves, so a bare pointer into one
    hands the reader a decision that no longer holds. Require a forward link on the ADR, and require
    every citation from outside docs/adr/ to say the target is superseded."""
    superseded = set()
    for path in adr_files():
        fn = os.path.basename(path)
        status = status_line(path)
        if not STATUS_DEAD.search(status):
            continue
        superseded.add(fn)
        forward = [m for m in ADR_FILE.findall(status) if m != fn]
        if not forward:
            failures.append(f'docs/adr/{fn}: status says superseded but links to no successor. '
                            f'Add the link so a reader can walk to the live decision.')
    if not superseded:
        return
    for ext in ('.scala', '.md'):
        for path in walk(ext):
            if os.path.normpath(path).startswith(os.path.normpath(ADR_DIR)):
                continue          # ADRs legitimately discuss one another
            for n, line in enumerate(open(path).read().split('\n'), 1):
                for fn in ADR_FILE.findall(line):
                    if fn in superseded and not CITE_MARKER.search(line):
                        failures.append(f'{path}:{n}: cites superseded ADR {fn} without saying so. '
                                        f'Point at its successor, or say "superseded" on this line.')


def measure():
    """Live numbers for the same things the standard's Baseline records, so a review compares
    like with like instead of re-deriving them by hand."""
    # Two populations, because the Baseline uses two and mixing them silently understates
    # compliance: the comment share is src/main, the block distribution is all of src.
    comment = total = 0
    sizes = []
    for path in walk('.scala'):
        if not path.startswith(os.path.join('.', 'src')):
            continue
        in_main = path.startswith(os.path.join('.', 'src', 'main'))
        lines = open(path).read().split('\n')
        if in_main:
            total += len(lines)
        run = 0
        for l in lines:
            st = l.strip()
            if in_main and st.startswith(('//', '/*', '*')):
                comment += 1
            if st.startswith('//'):
                run += 1
            else:
                if run:
                    sizes.append(run)
                run = 0
        if run:
            sizes.append(run)
    sizes.sort()

    def within(n):
        return 100 * sum(1 for x in sizes if x <= n) // len(sizes) if sizes else 100

    share = f'{100 * comment // total}%' if total else 'n/a (no src/main)'
    claude = (f'{word_count("CLAUDE.md")}' if os.path.exists('CLAUDE.md') else 'n/a')
    rules = ', '.join(f'{os.path.relpath(p, RULES_DIR)} {word_count(p)}' for p in rule_files())
    return {
        'comment share of src/main': f'{share}  (Baseline: 16%; 1% in March 2026)',
        'src // blocks within the review budget of 3': f'{within(3)}%  (Baseline: 88%)',
        f'src // blocks within the gate ceiling of {MAX_LINE_BLOCK}': f'{within(MAX_LINE_BLOCK)}%  (Baseline: 99%)',
        'CLAUDE.md words': f'{claude}  (budget: {MAX_CLAUDE_WORDS})',
        '.claude/rules words': f'{rules or "none"}  (budget: {MAX_RULE_WORDS} each)',
    }


def report():
    print('Documentation standard — review agenda\n')
    print(f'Open violations ({len(failures)}):')
    if not failures:
        print('  none.')
    for f in failures:
        print(f'  {f}')
    print()
    print('Measurements (compare against the Baseline section of the standard):')
    for k, v in measure().items():
        print(f'  {k}: {v}')

    long_adrs = [(p, n) for p in adr_files() if (n := word_count(p)) > MAX_ADR_WORDS]
    print(f'\nADRs over the review budget of {MAX_ADR_WORDS} words ({len(long_adrs)}):')
    if not long_adrs:
        print('  none.')
    for path, words in long_adrs:
        print(f'  {path} — {words}')

    print(f'\nWaivers ({len(waivers)}):')
    if not waivers:
        print('  none.')
    for rule, path, line, reason in sorted(waivers):
        print(f'  [{rule}] {path}:{line} — {reason}')
    by_rule = {}
    for rule, *_ in waivers:
        by_rule[rule] = by_rule.get(rule, 0) + 1
    for rule, n in sorted(by_rule.items()):
        if n >= WAIVER_THRESHOLD:
            print(f'\n  {rule} waived {n}x. That is evidence the threshold is wrong, not that the')
            print('  code is. Change the number or delete the rule; do not add a sixth waiver.')


check_blocks()
check_pointers()
check_rule_paths()
check_instruction_size()
check_adr_currency()

if '--report' in sys.argv:
    report()
    sys.exit(1 if failures else 0)

if failures:
    print('Documentation standard violations (docs/documentation-standard.md):\n')
    for f in failures:
        print(f'  {f}')
    sys.exit(1)
print('Documentation standard: OK')
