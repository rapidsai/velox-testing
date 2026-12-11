# Velox Agent Skills

Skills for AI coding agents (Claude Code and Cursor) working on Velox.

| Skill                                    | What it does                                                         |
| ---------------------------------------- | -------------------------------------------------------------------- |
| [`velox-self-review`](velox-self-review) | Reviews your local Velox changes before you push or request review   |

## Install

```bash
velox/skills/install.sh
```

This links each skill into `~/.claude/skills` and `~/.cursor/skills`. Restart
Claude Code or Cursor afterwards.

Skills are loaded per user, not from whichever repository is open, which is why
they need installing: a skill sitting in velox-testing would never activate
while you work in a Velox checkout.

| Option        | Effect                                               |
| ------------- | ---------------------------------------------------- |
| `--claude`    | Claude Code only                                     |
| `--cursor`    | Cursor only                                          |
| `--copy`      | Copy instead of symlink                              |
| `--uninstall` | Remove what the script installed                     |

The script never overwrites or removes a same-named skill it did not install.

**Updating:** with the default symlinks, `git pull` in velox-testing updates the
skill everywhere. With `--copy`, re-run the installer after pulling.

## `velox-self-review`

Run `/velox-self-review` inside your Velox checkout, and say what to review if
it is not everything on the branch: *"review my staged changes"*, *"self-review
velox/exec/"*.

By default it reviews everything not yet upstream: branch commits, uncommitted
changes, and new untracked source files, diffed against the merge base with
upstream `main` (the remote whose URL is `velox-foundation/velox` or the older
`facebookincubator/velox`, whatever you named it). It first explores freely,
reading whole files, base classes, and sibling components rather than only the
diff, then finishes with a fixed checklist of findings that recur in Velox
reviews. Findings come in one fixed format, numbered and graded 🔴/🟡/🟢.

**It is read-only.** It does not edit files or run git writes such as
`git fetch` or `git commit`; ask for fixes in a follow-up message. If your
upstream ref looks stale, it gives you the fetch command rather than running it.

The rules come from Velox's own `CODING_STYLE.md`, `CONTRIBUTING.md`, and
`.claude/CLAUDE.md`, which the skill consults from your checkout and follows over
its bundled references. [`SKILL.md`](velox-self-review/SKILL.md) holds the
workflow,
[`velox-review-checklist.md`](velox-self-review/references/velox-review-checklist.md)
is the final-pass checklist, and
[`velox-review-kb.md`](velox-self-review/references/velox-review-kb.md) holds
sources, severity grading, and the reasons behind rules, consulted as needed.
