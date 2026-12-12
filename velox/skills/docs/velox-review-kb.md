# Velox Review Knowledge Base

Background for maintainers of `velox-self-review`; the skill does not load this
file. It records where each rule comes from, how findings are graded, and why
the less obvious rules exist. The parts the agent needs are inlined in the
skill's `SKILL.md` and checklist; keep them in sync when this file changes.

## Sources and precedence

| Source                                                    | Covers                                                                  |
| --------------------------------------------------------- | ----------------------------------------------------------------------- |
| `CODING_STYLE.md`                                         | Style, API design, tests, comments, naming, headers, macros             |
| `CONTRIBUTING.md`                                         | PR process, CI, tests, benchmarks, PR size, new functions, fuzzing      |
| `.claude/CLAUDE.md`                                       | Condensed rules and the most common mistakes                            |
| `.claude/skills/pr-review/SKILL.md`                       | Review areas and severity                                               |
| `website/docs/community/01-design-philosophy.md`          | Reliability, readability, data-driven performance                       |
| `website/docs/community/03-components-and-maintainers.md` | Who maintains each component                                            |

Paths are relative to the checkout, which wins over this file. Cite the most
specific source. Where the docs are silent, ask rather than invent a rule.

## Severity

| Label             | Use for                                                                                     |
| ----------------- | ------------------------------------------------------------------------------------------- |
| 🔴 **Critical**   | Wrong results, memory safety, races, data loss, crashes, or hangs; never style alone        |
| 🟡 **Suggestion** | Design, tests, performance, and written rules that affect maintainability or clarity        |
| 🟢 **Nitpick**    | Style, naming, comments, and slips with negligible impact                                   |

Grade the impact, not the rule: a combined `VELOX_CHECK`, a multi-statement
header body, naming, comments, or a scratch allocation on the wrong memory
resource is 🟢 or at most 🟡.

Design-philosophy values are trade-offs, not mandates: reliability over
cleverness, code written for the reader, performance work driven by data. Frame
them as questions. Readability and test quality draw the most review comments,
so a correct change that is hard to read still comes back.

## Why the less obvious rules exist

**`getOutput()` without `std::move()`.** Many operators' `isFinished()` returns
`noMoreInput_ && !input_`. Copying `input_` out leaves it set, so the operator
never finishes and the driver keeps polling it
([velox#17150](https://github.com/facebookincubator/velox/pull/17150)).

**Shadowed members.** A subclass member with the same name as a base member
hides it. The base `close()` or destructor releases its own copy, and the
subclass's stays alive or leaks.

**`stream`, `mr`, and temporaries in GPU code.** cuDF APIs default these
arguments. Omitting `stream` runs work on the default stream instead of the
operator's, which races or serializes. Omitting `mr` allocates outside the
intended memory resource. A device buffer whose owner leaves scope before the
stream synchronizes is freed while kernels still read it.

**Failing-first tests.** A test that passes with and without the fix proves
nothing.

**Error categories and forms.** The macro sets the error category:
`VELOX_USER_*` raises a user error, `VELOX_CHECK_*` an internal runtime error,
so swapping them blames the wrong side. Comparison forms print both operands on
failure, and one condition per check names the one that broke.

**`*Utils`, `*Helpers`, `*Common`.** Generic names attract unrelated functions
and lose cohesion. Name the file or class after the concept it represents.

**Header bodies and `using` in headers.** Both cost every file that includes the
header: longer builds, exposed internals, and polluted namespaces.

**`friend` and `FRIEND_TEST`.** They couple tests to private state. Test
through the public API, or redesign it.

**Macros.** Arguments are substituted as text (`MUL(2, 1 + 1)`), and macros
ignore scope. Inline functions, templates, and `constexpr` do not have these
problems.

**`std::string` constants.** Dynamic initialization risks the static
initialization order fiasco; a `std::string_view` literal has none.

**`TestValue`.** It tests implementation details and breaks under refactoring.

**`VELOX_ASSERT_THROW` with a message.** Spelling out the message forces a
judgment on whether it is actionable; in production it is the whole diagnosis.

**PR size and scope.** Review effectiveness drops past ~400 lines
(`CONTRIBUTING.md`). Mixed concerns make both review and bisecting harder.

## What Velox reviewers flag most

Mined from 2,487 review comments on 80 Velox PRs (March 2026). None of this is
in the repository docs. Severity decides the order of findings; this table
says what a correct change will still be asked to fix.

| Theme                    | Share | Typical comment                                                  |
| ------------------------ | ----- | ---------------------------------------------------------------- |
| Readability and clarity  | 31.7% | "Would write this a slightly different way to make it readable"  |
| Test quality             | 18.1% | "I cannot review this test because I cannot understand it"       |
| Correctness, edge cases  | 13.6% | "What happens when this is null, empty, or zero?"                |
| Code organization        | 9.7%  | "Is this an unrelated fix? Maybe extract it into a separate PR"  |
| Naming and style         | 7.8%  | "Rename to be more descriptive"                                  |
| Performance              | 7.0%  | "Better to add a field than allocate a vector every time"        |
| API design               | 6.4%  | "Can this method move to the PlanNode itself?"                   |
| Documentation            | 4.5%  | "Please document this member"                                    |
| Error handling           | 3.8%  | "Just throw `VELOX_FAIL` or `VELOX_NYI` here"                    |
| Memory safety            | 3.1%  | "Allocate this in `prepareRead()`; you should not need to here"  |

The most repeated specific requests, by comment count: simplify logic with a
concrete rewrite (329), cover null, empty, and boundary inputs in tests (287),
remove unused code and includes (162), split unrelated changes into their own
PR (125), extract duplicated code into one function (80), explain hard-coded
test values (36), use a `VELOX_CHECK_*` comparison form (34), spell out
abbreviated names (28), and put runtime data at the end of error messages (16).

## Component notes

Facts about Velox's structure that decide whether a change is complete. Check
the ones that touch the change during Step 2.

- **Scan filters have more than one source.** A `ScanSpec` filter comes from
  the query or from a dynamic filter that a join pushes into the scan
  (`DataSource::addDynamicFilter`, then `ScanSpec::setFilter`). Code that
  rejects or throws on a filter also fails join queries in the middle of a
  scan.
- **Statistics prune at two levels.** Whole splits are pruned with
  `common::testFilters` on file statistics, called from `FileSplitReader`, and
  row groups or stripes with `SelectiveColumnReader::filterRowGroups`. A guard,
  version check, or type case added at one level usually belongs at the other.
- **Shared layers are format-neutral.** `velox/dwio/common` and
  `velox/connectors/common` serve Parquet, DWRF, and Nimble. Format-specific
  parameters and behavior belong behind the format's own reader.
- **Data outlives the code that reads it.** Files from old writers carry their
  writers' bugs (Parquet statistics from old parquet-mr releases, for example),
  and workers of different versions talk to each other during rolling upgrades.
  New readers and protocol changes have to accept both.

## Naming conventions

| Casing             | Applies to                         |
| ------------------ | ---------------------------------- |
| `PascalCase`       | Types, file names                  |
| `camelCase`        | Functions, member/local variables  |
| `camelCase_`       | Private and protected members      |
| `snake_case`       | Namespaces, build targets          |
| `UPPER_SNAKE_CASE` | Macros                             |
| `kPascalCase`      | Static constants, enumerators      |

Test-only methods take a `testing` prefix and debug-only query configs a `debug`
prefix. Accepted abbreviations: `id`, `url`, `sql`, `expr`, and loop indices.

## PR conventions

From `CONTRIBUTING.md`:

- Titles are `<type>[(scope)]: <description>`, with type one of `feat`, `fix`,
  `perf`, `build`, `test`, `docs`, `refactor`, `misc`. Breaking changes append
  `!` and add a `BREAKING CHANGE:` footer.
- Red CI is not ignored, even if it seems preexisting; link the existing issue.

## When to ask for benchmarks or fuzzing

Ask for before-and-after benchmarks on a representative workload when a change
claims a speedup, replaces an algorithm in a hot path, or adds copies or
allocations to performance-sensitive code.

Ask for a fuzzer run for new scalar functions (`velox_expression_fuzzer_test`
is mandatory) and for changes to expression evaluation, casting, serialization,
input validation, or parsing. Ask only where the component has a fuzzer in Velox
mainline: cuDF does not yet (`velox/experimental/cudf/README.md`).

## Judgment areas

No written rule covers these, so phrase findings as questions:

- `shared_ptr` versus `unique_ptr` for shared ownership.
- How much template metaprogramming is acceptable.
- Strong versus basic exception-safety guarantees.
- Logging levels.
- Lock granularity and ordering; there is no documented lock hierarchy.
- One test class per file versus several.
- What counts as a significant benchmark gain; there is no coverage target.
- When `TestValue` is justified.
- Virtual versus non-virtual methods.
- Component invariants in memory, exec, vector, connectors, and fuzzers, which
  live in local code, tests, and design docs.
