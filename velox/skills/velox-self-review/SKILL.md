---
name: velox-self-review
description: Use this skill to self-review your local Velox changes before pushing them and requesting review.
---

# Velox Self-Review

Don't edit files or run git writes such as `fetch`, `checkout`, or `commit`;
the author applies fixes.

## References

| File                                                      | Use                                                                        |
| --------------------------------------------------------- | -------------------------------------------------------------------------- |
| `CODING_STYLE.md`, `.claude/CLAUDE.md`, `CONTRIBUTING.md` | Velox's rules, in the checkout under review; they win over the files below |
| `.claude/skills/pr-review/SKILL.md`                       | Velox's review priorities, when present                                    |
| `references/velox-review-checklist.md`                    | Recurring Velox review findings, for Step 3                                |

## Step 1: Collect the change set

Review what the user asks for. By default, that is everything not yet
upstream: branch commits, uncommitted changes, and new untracked source files.
Narrow it when the user names staged or uncommitted changes, or paths.

Diff against the merge base with upstream `main`, not `main`'s tip; find
upstream by the remote whose URL is `velox-foundation/velox` or
`facebookincubator/velox`, since remote names vary. Commits that landed on
`main` after the merge base are not part of the change, and code they added is
not something this change removes.
Include new untracked `.cpp`, `.h`, `.cu`, `.py`, `.cmake`, and `CMakeLists.txt`
files, not editor caches or logs.

The commit subjects stand in for a PR description; treat their claims as
things to verify. Commits by other authors are normal on a shared branch:
review them, and do not stop. If the range looks like upstream history, such
as many unrelated authors, say the base ref may be stale and give the fetch
command.

## Step 2: Explore freely

Review the way an experienced Velox reviewer would, following whatever looks
wrong. Keep a running list of every potential problem as you go, however small
or uncertain, and rank only at the end. There is no cap on findings: a
correctness bug left out costs more than one extra suggestion.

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
- Classify the change type: bug fix, performance, new API, refactor, new
  function, tests only, or docs only. Mixed types are a finding in themselves.

Then ask of the change, keeping in mind how Velox fits together: a scan filter
can come from the query or from a join's dynamic filter; statistics prune both
whole splits (`testFilters`) and row groups (`filterRowGroups`);
`velox/dwio/common` and `velox/connectors/common` are format-neutral; and files
from old writers and workers of other versions must still be read correctly.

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

## Step 3: Finish with the checklist

Work through `references/velox-review-checklist.md` against the changed lines:
every general section plus the row for the change type. Its findings add to the
Step 2 list and never replace one. Then make one pass for what Velox reviewers
flag most in mined review comments: readability, test quality, and
organization. Offer a concrete rewrite rather than a vague concern.

Before writing the output, verify every item on the list against the code, and
drop or downgrade what does not hold. A false finding costs the author more
time than a missed nit.

- Check the code at the merge base. A problem that already exists there is
  pre-existing: leave it out, or report it as 🟢 and say so.
- Check that each example input actually reaches the code it describes, and
  that each suggested fix keeps what the code handles today.
- Report only problems. Don't add statements that code is correct, safe, or
  complete; if something that matters could not be checked, say what.

## Output

```text
### Summary
<1-2 sentences: what the change does; ready to push, or fix first.>

### Critical Issues (🔴)
- **F1** [file:line] Issue. Why it matters. Fix.

### Suggestions (🟡)
- **F2** [file:line] Issue. Why it matters. Fix.

### Nitpicks (🟢)
- **F3** [file:line] Issue.
```

🔴 is for wrong results, memory safety, races, data loss, crashes, or hangs,
never style; 🟡 for design, tests, performance, and written rules that matter;
🟢 for style, naming, comments, and slips with negligible impact. Before rating
anything 🔴, confirm it against the full declaration and say what you checked.
Where the docs are silent, ask rather than assert.
