# Velox Review Checklist

## Correctness and safety

- Test expectations are not updated to match buggy output.
- Ownership and lifetimes are clear: nothing can dangle or race. Temporaries
  outlive the async or stream work that uses them. New state and resources are
  released on every path, including close, cancel, and in-flight teardown.
- No new member shadows a base-class member.
- An operator's `getOutput()` returns a member with `std::move()`.
- GPU and cuDF calls pass the intended `stream` and `mr`, checked against the
  declaration.
- Wire and file formats stay readable by older builds, or the break is stated;
  data from older writers and builds is still read correctly.
- No silent workaround of an infrastructure, CI, or upstream bug.
- Overrides match the base class's virtuals; patterns match sibling operators.
- Null, empty, max, overflow, NaN and Inf, and first and last iterations are
  handled.

## Errors and checks

- `VELOX_CHECK_*` for internal errors, `VELOX_USER_CHECK_*` for user errors.
- Comparison forms (`VELOX_CHECK_LT(a, b)`, not `VELOX_CHECK(a < b)`), one
  condition per check.
- `VELOX_FAIL()` or `VELOX_USER_FAIL()` to throw unconditionally,
  `VELOX_UNREACHABLE()` for impossible branches, `VELOX_NYI()` for unimplemented
  paths.
- Runtime data at the end of the message: `"Column is ambiguous: {}"`.

## Structure and API

- No `goto`, `friend`, or `FRIEND_TEST`.
- Method bodies in headers are one statement at most; the rest are in `.cpp`.
- No `using namespace` or `using X::Y` in headers.
- No files or classes named `*Utils`, `*Helpers`, or `*Common`.
- No `#define` where an inline function, template, or constant works.
- Minimal public API; no default arguments that every caller could pass.
- Free functions in an anonymous namespace over private or static methods,
  defined near their use.
- No duplicated code that could be shared, dead code, or unused includes.
- `std::string_view` for parameters and constant literals; not `std::string`
  constants or `folly::StringPiece`. `std::optional`, not folly or boost.
- Value types over `std::optional` over `std::unique_ptr`.

## Names, variables, comments

- Full names (`value`, `index`, not `val`, `idx`); `numRows`, not `rowCount`;
  casing: `PascalCase` types and files, `camelCase` functions and variables,
  `camelCase_` private members, `kPascalCase` constants, `UPPER_SNAKE_CASE`
  macros.
- `size_t size{0}`, `10'000`, trailing commas in multi-line lists, smallest
  scope.
- Every class, non-trivial method, and member is documented, once, in the
  header. Comments start with an active verb, are full sentences, explain why,
  and do not restate the name.
- `// TODO: Description.`, with no username.

## Tests

- A bug fix has a test that fails without the fix.
- Logic changes have unit tests: happy path, edge cases, error paths.
- New tests run in CI, not only as `DEBUG_ONLY_TEST_F` or behind labels or
  build flags that CI never enables.
- New tests sit next to related tests, not at the end of the file.
- gtest matchers for collections (`ElementsAre`, `UnorderedElementsAre`,
  `IsEmpty`, `SizeIs`).
- `VELOX_ASSERT_THROW(expr, "message")`, not `EXPECT_THROW`.
- No `TestValue` where the public API can test the behavior.
- `/*argName=*/value` for constant arguments; hard-coded values explained.
- New sources, libraries, and test targets are listed in `CMakeLists.txt` in
  alphabetical order, next to related entries.

## Scope

- No unrelated changes or format churn mixed with logic.
- Performance claims come with before-and-after benchmarks.
- Over ~400 changed lines, expect a request to split.
- Specialized components: name the maintainers to ask for review.
- PR title is `<type>[(scope)]: <description>`, with type `feat`, `fix`, `perf`,
  `build`, `test`, `docs`, `refactor`, or `misc`.

## By change type

| Change         | Also check                                                                                                                                                                                                                                                                                |
| -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Bug fix        | Root cause fixed, not the symptom; causation verified, not inferred from commit messages; related edge cases tested.                                                                                                                                                                      |
| Performance    | Representative workload; gain justifies the complexity; no new hot-path copies or allocations; adaptive behavior over a new config knob; no regressions elsewhere.                                                                                                                        |
| New public API | `///` docs on every public item; no leaked internals or testing-only seams.                                                                                                                                                                                                               |
| Refactor       | Existing tests unchanged, or changes justified; no behavior change.                                                                                                                                                                                                                       |
| New function   | Semantics match the reference engine's linked docs (Spark: 3.5, ANSI off); type dispatch covers exactly the registered signatures; corner-case tests; expression fuzzer run where mainline has one (not yet for cuDF); `.rst` entry under `velox/docs/functions/`, in alphabetical order. |
| Tests only     | Tests verify semantics, not the current implementation; fast, isolated, repeatable.                                                                                                                                                                                                       |
| Docs only      | Matches current code; examples correct; claims backed by evidence.                                                                                                                                                                                                                        |
