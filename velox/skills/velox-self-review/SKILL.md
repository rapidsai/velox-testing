---
name: velox-self-review
description: Review your own local Velox changes before you push or request review — the current branch against upstream main, only staged changes, or specific files — for memory safety, lifetimes, correctness, concurrency, and Velox idiom violations that CI cannot catch. Use when asked to self-review, pre-review, or check local or uncommitted changes in a Velox checkout. Add "deep review" or --deep for a second, bugs-and-architecture-focused pass.
---

# Velox Self-Review

Reviews local Velox changes before they are pushed, for what CI cannot catch:
memory safety, lifetimes, correctness, concurrency, and Velox idioms. It reviews
local code only; to review someone else's PR, check out their branch.

## Usage

| Invocation                         | Reviews                                                               |
| ---------------------------------- | --------------------------------------------------------------------- |
| `/velox-self-review`               | Everything not yet upstream: branch commits + uncommitted + new files |
| `/velox-self-review --staged`      | Only what is staged                                                   |
| `/velox-self-review --uncommitted` | Only uncommitted work, ignoring commits already on the branch         |
| `/velox-self-review <path>...`     | Any of the above, restricted to these files or directories            |
| `/velox-self-review --base <ref>`  | Compare against `<ref>` instead of the discovered upstream `main`     |
| `/velox-self-review --deep`        | Adds the second-opinion pass (also "deep review")                     |

## Ground rules

- Read-only until the author asks for fixes: no file edits and no git writes
  (`fetch`, `checkout`, `stash`, `reset`, `add`, `commit`, `rebase`). When one is
  needed, such as for a stale base ref, give the author the command.
- Never commit or push, even after applying fixes.
- The checkout's `CODING_STYLE.md`, `.claude/CLAUDE.md`, and `CONTRIBUTING.md`
  are the rules. The bundled references are a snapshot; where they disagree,
  follow the checkout and cite it.

## References

| File                                   | Holds                                                                                                 | Read                                                                                  |
| -------------------------------------- | ----------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `references/velox-review-checklist.md` | Fixed list of recurring review findings                                                               | In Step 4, item by item                                                               |
| `references/velox-review-kb.md`        | Sources, severity grading, why rules exist, what reviewers flag most, component notes, judgment areas | Component notes in Step 3; reviewer themes in Step 4; the rest when grading or citing |

## Step 1: Read the standards

From the checkout under review, read `CODING_STYLE.md` and `.claude/CLAUDE.md`,
and `.claude/skills/pr-review/SKILL.md` when present: this skill applies
Velox's own review priorities to local changes.

## Step 2: Collect the change set

Confirm this is a Velox checkout by its files, not its remote name; stop if not:

```bash
ROOT=$(git rev-parse --show-toplevel) || { echo "not a git repository"; exit 1; }
[ -d "$ROOT/velox" ] && [ -f "$ROOT/CODING_STYLE.md" ] || echo "not a Velox checkout"
```

Find upstream `main` by its URL, `velox-foundation/velox` or the older
`facebookincubator/velox` (SSH or HTTPS), since remotes may be named anything.
Honour `--base <ref>`.

```bash
BASE_REF=""
for remote in $(git remote); do
  url=$(git remote get-url "$remote"); url=${url%/}; url=${url%.git}
  case "$url" in
    *[:/]velox-foundation/velox | *[:/]facebookincubator/velox)
      git rev-parse --verify -q "$remote/main" >/dev/null && { BASE_REF="$remote/main"; break; } ;;
  esac
done
for fallback in origin/main main; do
  [ -n "$BASE_REF" ] && break
  git rev-parse --verify -q "$fallback" >/dev/null && BASE_REF="$fallback"
done
MERGE_BASE=$(git merge-base HEAD "$BASE_REF")
```

| Mode            | Tracked changes          | New untracked files |
| --------------- | ------------------------ | ------------------- |
| default         | `git diff "$MERGE_BASE"` | `new_source_files`  |
| `--uncommitted` | `git diff HEAD`          | `new_source_files`  |
| `--staged`      | `git diff --cached`      | none                |

Untracked new sources are part of the change, but most untracked files (such as
clangd's `.cache/`, logs, notes) are not. Keep only these:

```bash
new_source_files() {
  git ls-files --others --exclude-standard \
    | grep -vE '(^|/)\.' \
    | grep -E '\.(cpp|cc|h|hpp|cu|cuh|py|cmake)$|(^|/)CMakeLists\.txt$|^velox/docs/.*\.rst$'
}
```

List in the Summary any untracked files that look related but were filtered
out. Append `-- <path>...` when paths were given. Stop if the change set is
empty.

Run `git log --format='%h %ae %s' "$MERGE_BASE"..HEAD`. The commit subjects
stand in for a PR title and description; treat their claims as things to
verify. Commits by other authors are normal on a shared branch or a checked-out
PR: review them, and do not stop. If the range looks like upstream history
instead, such as many unrelated authors, say in the Summary that the base ref
may be stale and give the fetch or `--base` command.

## Step 3: Explore freely

Review the way an experienced Velox reviewer would, following whatever looks
wrong. Keep a running list of every potential problem as you go, however small
or uncertain, and rank only at the end. There is no cap on findings: a
correctness bug left out costs more than one extra 🟡. Rank correctness and
safety first, then readability, tests, and organization.

- Read every new and modified file in full. Above 1500 lines, read at least the
  class declaration, constructor, destructor, every changed method, and context
  around each hunk; treat the rest as unread. Issue these reads in one batch.
- For a new subclass, read the base class header in full: overridden virtuals,
  shadowed members, cleanup order in `close()` and the destructor.
- Compare with a sibling component in the same directory for state machines,
  stream synchronization, error paths, and naming.
- Confirm each non-trivial call against its declaration before citing it; a
  grep hit is a lead, not a signature.
- For deleted files, grep for remaining references.
- Trace boundaries (null, empty, max, first and last iteration), failure modes,
  concurrency, and the lifetime of every temporary across async or stream work.
- Use `git log` and `git blame` to recover intent.
- Check the KB's component notes that touch the change.
- Classify the change type: bug fix, performance, new API, refactor, new
  function, tests only, or docs only. Mixed types are a finding in themselves.

Then ask of the change:

- What happens to each new message, state, or resource across its whole
  lifecycle, including while in flight during close, cancel, or teardown, after
  a send fails, and after the peer has already finished?
- Which paths across components and connectors skip the new logic, such as
  filter-only columns, or Iceberg where Hive is handled? Which existing callers
  newly reach it with inputs nobody tested, such as dynamic filters, or the
  file-level path next to the row-group one?
- What does the change trust that something else produced: file statistics and
  metadata, wire messages, configs, another operator's output? What do older
  writers, older or newer builds, and other engines put there? Can older builds
  still read what this writes, on the wire or on disk?
- Is each guard or fallback the narrowest correct one, not over-conservative?
- Is this change the second copy of an existing pattern? Should it share one
  helper or rule?
- Do arguments with side effects depend on evaluation order?
- Does type dispatch cover exactly what the docs and declared signatures allow?
- What does each batch, row, or call cost as state grows? Look for copies,
  rebuilds, and allocations proportional to accumulated state, not to input.
- Which test reaches each new branch, error path, and cleanup or unwind
  handler? Which input shapes do the tests miss, such as partial matches, mixed
  batches, or the last of many?
- Do the new tests run in CI, given `DEBUG_ONLY_TEST_F`, labels, build flags,
  and the CI configs?

## Step 4: Finish with the checklist

Work through `references/velox-review-checklist.md` against the changed lines:
every general section plus the row for the change type. It catches the
recurring misses that free exploration skips. Its findings add to the Step 3
list and never replace one; most are 🟢. Do not re-report Step 3 findings.

Then make one pass for what Velox reviewers flag most, per the KB's table of
the same name: readability, test quality, and organization. Offer a concrete
rewrite rather than a vague concern.

Before writing the output, verify every item on the list against the code,
including any claim that something is correct or safe.

## Output

Use this format so reviews read the same across authors:

```text
### Summary
<1-2 sentences: what the change does; ready to push, or fix first.>

### Critical Issues (🔴)
- **F1** [file:line] Issue. Why it matters. Checked: <what you read>. Fix.

### Suggestions (🟡)
- **F2** [file:line] Issue. Why it matters. Fix.

### Nitpicks (🟢)
- **F3** [file:line] Issue.

### Positive Observations
<Optional, 1-2 sentences, only on what you verified.>
```

Grade by impact, per the KB's severity table: 🔴 is for correctness, safety,
data loss, or crashes only, never for style. Before rating anything 🔴, confirm
it against the full declaration or definition, such as the whole CMake helper
including its aliases, and say what you checked.

Number findings F1 to Fn across sections. Cite exact lines, report each issue
once, and skip what CI catches. Report a small issue as 🟢 rather than dropping
it on an unverified assumption. Where the docs are silent, ask rather than
assert. With no findings, say so; do not pad.

## After the review

Offer to apply fixes by ID ("Fix F1 and F3?"). Apply only the chosen ones,
re-reading each region first, then summarize the changes per ID. The author
commits.

## Deep mode

Triggered by `--deep`, "deep review", or "second opinion". After the standard
review, launch a read-only subagent with the current model, without checking
model availability. Give it the change set, both references, and the standard
findings. It reports only new 🔴 or 🟡 findings on logic bugs, invariants,
lifetimes and ownership, state machines, concurrency, exception safety, and
architecture (layering, coupling, API boundaries); no style nits. If no subagent
is available, run that pass yourself.

Merge the results: drop duplicates, keep the higher severity, continue the ID
sequence, and tag the new findings `(deep)`.
