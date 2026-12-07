# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the TPC-Havoc runner helpers (no Presto, DuckDB or BenchBox needed).

Run with: python -m pytest presto/testing/tpc_havoc/tpc_havoc_runner_test.py
"""

import datetime
import decimal
import itertools
import json
import subprocess
import sys
import types
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import havoc_queries
import nightly_summary
import result_utils
import run_tpc_havoc

ALL_IDS = ["Q1", "Q1_V1", "Q1_V2", "Q2", "Q2_V1", "Q10", "Q10_V1"]


def test_select_all_sorted_numerically():
    assert havoc_queries.select_query_ids(ALL_IDS, None) == ["Q1", "Q1_V1", "Q1_V2", "Q2", "Q2_V1", "Q10", "Q10_V1"]


def test_select_group_and_variant_adds_base():
    assert havoc_queries.select_query_ids(ALL_IDS, "2, Q10_V1") == ["Q2", "Q2_V1", "Q10", "Q10_V1"]
    assert havoc_queries.select_query_ids(ALL_IDS, "q1_v2") == ["Q1", "Q1_V2"]


@pytest.mark.parametrize("spec", ["Q3", "Q1_V9", "foo"])
def test_select_rejects_unknown(spec):
    with pytest.raises(ValueError):
        havoc_queries.select_query_ids(ALL_IDS, spec)


@pytest.fixture
def fake_benchbox(monkeypatch):
    """A BenchBox 0.5.1 module whose install metadata (direct_url.json) the test sets."""
    vendor = types.SimpleNamespace(_runtime_pin={"version": "30.31.0.1"})
    benchbox = types.SimpleNamespace(__version__="0.5.1", _vendor=vendor)
    monkeypatch.setitem(sys.modules, "benchbox", benchbox)
    monkeypatch.setitem(sys.modules, "benchbox._vendor", vendor)

    def install(direct_url):
        metadata = types.SimpleNamespace(read_text=lambda name: json.dumps(direct_url))
        monkeypatch.setattr(havoc_queries, "distribution", lambda name: metadata)

    return install


def test_benchbox_version_of_wheel_install(fake_benchbox):
    url = "https://files.pythonhosted.org/packages/benchbox-0.5.1-py3-none-any.whl"
    fake_benchbox({"url": url, "archive_info": {}})
    assert havoc_queries.benchbox_version() == {
        "version": "0.5.1",
        "commit": None,
        "source": url,
        "sqlglot": "30.31.0.1",
    }


def test_benchbox_version_of_editable_install_reads_its_own_checkout(fake_benchbox, tmp_path):
    git = ["git", "-C", str(tmp_path), "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run([*git, "commit", "-q", "--allow-empty", "-m", "x"], check=True)
    head = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
    fake_benchbox({"url": f"file://{tmp_path}", "dir_info": {"editable": True}})
    assert havoc_queries.benchbox_version() == {
        "version": "0.5.1",
        "commit": head,
        "source": str(tmp_path),
        "sqlglot": "30.31.0.1",
    }


def test_infer_scale_factor():
    assert run_tpc_havoc.infer_scale_factor("tpch_sf100") == 100
    assert run_tpc_havoc.infer_scale_factor("sf1_v2_float") == 1
    assert run_tpc_havoc.infer_scale_factor("sf_0_1") == 0.1
    assert run_tpc_havoc.infer_scale_factor("bench") is None


def test_normalize_presto_decimal_and_date_vs_duckdb():
    presto = result_utils.presto_rows_to_frame(
        [["A", "12.50", "1995-03-15", 3]], ["flag", "revenue", "d", "n"], ["varchar", "decimal(15,2)", "date", "bigint"]
    )
    assert isinstance(presto.iloc[0, 1], decimal.Decimal)
    duck = pd.DataFrame({"flag": ["A"], "revenue": [12.5], "d": [pd.Timestamp("1995-03-15")], "n": [3]})
    a = result_utils.normalize_frame(presto, ["varchar", "decimal(15,2)", "date", "bigint"])
    b = result_utils.normalize_frame(duck)
    assert list(a.iloc[0]) == list(b.iloc[0]) == ["A", 12.5, "1995-03-15", 3.0]
    c = result_utils.normalize_frame(pd.DataFrame({"d": [datetime.date(1995, 3, 15)]}))
    assert c.iloc[0, 0] == "1995-03-15"


def test_compare_is_order_insensitive_without_order_by():
    a = pd.DataFrame({"k": ["x", "y"], "v": [1.0, 2.0]})
    b = pd.DataFrame({"k": ["y", "x"], "v": [2.0, 1.0 + 1e-9]})
    assert result_utils.compare(a, b, "SELECT k, v FROM t")[0]
    ok, msg = result_utils.compare(a, pd.DataFrame({"k": ["x", "y"], "v": [1.0, 2.5]}), "SELECT k, v FROM t")
    assert not ok and "mismatch" in msg


def test_variant_without_limit_is_cut_to_base_top_n():
    base_sql = 'SELECT "k", "v" FROM t ORDER BY "v" DESC NULLS FIRST, "k" LIMIT 2'
    base = pd.DataFrame({"k": ["c", "b"], "v": [30.0, 20.0]})
    variant = pd.DataFrame({"kk": ["a", "b", "c"], "vv": [10.0, 20.0, 30.0]})  # unordered, no LIMIT
    assert result_utils.compare_variant_to_base(variant, base, base_sql) == (True, None)
    wrong = pd.DataFrame({"kk": ["a", "b", "c"], "vv": [10.0, 21.0, 30.0]})
    assert not result_utils.compare_variant_to_base(wrong, base, base_sql)[0]


def test_variant_with_extra_rows_and_no_base_limit_fails():
    base = pd.DataFrame({"k": ["a"]})
    variant = pd.DataFrame({"k": ["a", "b"]})
    ok, msg = result_utils.compare_variant_to_base(variant, base, "SELECT k FROM t")
    assert not ok and "Row count mismatch" in msg


ISSUES = [
    {"query": "Q16_V6", "check": "base", "match": "mismatch", "reason": "benchbox"},
    {"query": "Q13_*", "check": "execution", "engines": ["gpu"], "reason": "gpu"},
    {"query": ["Q2_V1", "Q2_V2"], "scale_factors": [100], "reason": "sf100"},
]


def test_known_issue_matching():
    match = run_tpc_havoc.match_known_issue
    assert match(ISSUES, "Q16_V6", "base", "Found 5 mismatch(es)", "cpu", 10)["reason"] == "benchbox"
    assert match(ISSUES, "Q16_V6", "duckdb", "Found 5 mismatch(es)", "cpu", 10) is None
    assert match(ISSUES, "Q16_V6", "base", "Row count", "cpu", 10) is None
    assert match(ISSUES, "Q13_V4", "execution", "boom", "gpu", 10)["reason"] == "gpu"
    assert match(ISSUES, "Q13_V4", "execution", "boom", "cpu", 10) is None
    assert match(ISSUES, "Q2_V2", "reference", "x", "cpu", 100)["reason"] == "sf100"
    assert match(ISSUES, "Q2_V2", "reference", "x", "cpu", 10) is None


def test_engine_glob_covers_gpu_fallback_modes():
    issues = [
        {"query": "Q8_V10", "engines": ["gpu*"], "reason": "both"},
        {"query": "Q1", "engines": ["gpu-no-fallback"], "reason": "no-fallback only"},
    ]
    match = run_tpc_havoc.match_known_issue
    assert match(issues, "Q8_V10", "execution", "x", "gpu", 10)["reason"] == "both"
    assert match(issues, "Q8_V10", "execution", "x", "gpu-no-fallback", 10)["reason"] == "both"
    assert match(issues, "Q8_V10", "execution", "x", "cpu", 10) is None
    assert match(issues, "Q1", "execution", "x", "gpu-no-fallback", 10)["reason"] == "no-fallback only"
    assert match(issues, "Q1", "execution", "x", "gpu", 10) is None


def _record(qid, checks):
    return {"query_id": qid, "checks": {k: dict(v) for k, v in checks.items()}}


def test_classify_failures_new_known_and_unexpected_pass():
    rec = _record("Q16_V6", {"execution": {"status": "passed"}, "base": {"status": "failed", "message": "mismatch"}})
    run_tpc_havoc._classify_failures(rec, ISSUES, "cpu", 10)
    assert rec["failures"] == [{"check": "base", "known": True}] and not rec["has_new_failure"]

    rec = _record("Q13_V1", {"execution": {"status": "failed", "message": "ERROR"}})
    run_tpc_havoc._classify_failures(rec, ISSUES, "cpu", 10)
    assert rec["has_new_failure"]

    rec = _record("Q13_V1", {"execution": {"status": "passed"}, "base": {"status": "passed"}})
    run_tpc_havoc._classify_failures(rec, ISSUES, "gpu", 10)
    assert not rec["failures"] and rec["unexpected_passes"] == ["gpu"]


def test_known_issues_file_parses():
    issues = run_tpc_havoc.load_known_issues(run_tpc_havoc.DEFAULT_KNOWN_ISSUES)
    assert isinstance(issues, list)


@pytest.mark.parametrize(
    "message",
    [
        "GENERIC_INTERNAL_ERROR: allowCpuFallback Replacement with cuDF operator failed: strict mode rejects operator",
        "GENERIC_INTERNAL_ERROR: !isPureCpuOperator Replacement with cuDF operator failed",
    ],
)
def test_default_known_issues_match_both_cudf_replacement_errors(message):
    issues = run_tpc_havoc.load_known_issues(run_tpc_havoc.DEFAULT_KNOWN_ISSUES)
    assert run_tpc_havoc.match_known_issue(issues, "Q1_V10", "execution", message, "gpu-no-fallback", 10)
    assert run_tpc_havoc.match_known_issue(issues, "Q1_V10", "execution", message, "gpu", 10) is None


REFERENCE_LIMITATION = {
    "query": "Q1",
    "check": "duckdb",
    "reference_unavailable": True,
    "match": "no such function",
    "reason": "DuckDB lacks f()",
}


def test_missing_reference_is_incomplete_not_a_failure():
    unavailable = {"status": "unavailable", "message": "DuckDB reference error: boom"}
    rec = _record("Q1", {"execution": {"status": "passed"}, "duckdb": unavailable})
    run_tpc_havoc._classify_failures(rec, ISSUES, "cpu", 10)
    assert rec["incomplete"] == [{"check": "duckdb", "known": False}] and rec["has_new_incomplete"]
    assert rec["failures"] == [] and not rec["has_new_failure"]


def test_query_without_result_is_not_also_incomplete():
    check_against = run_tpc_havoc._check_against
    assert check_against(None, None, "", "missing", missing_status="unavailable")["status"] == "not-validated"
    assert check_against(pd.DataFrame({"x": [1]}), None, "", "missing")["status"] == "not-validated"
    assert check_against(pd.DataFrame({"x": [1]}), None, "", "missing", missing_status="unavailable") == {
        "status": "unavailable",
        "message": "missing",
    }
    not_validated = {"status": "not-validated", "message": "query has no result"}
    checks = {"execution": {"status": "failed", "message": "ERROR"}, "duckdb": not_validated, "base": not_validated}
    rec = _record("Q1_V1", checks)
    run_tpc_havoc._classify_failures(rec, [], "cpu", 10)
    assert rec["failures"] == [{"check": "execution", "known": False}] and rec["incomplete"] == []


def test_reference_limitations_and_mismatches_are_matched_separately():
    match = run_tpc_havoc.match_known_issue
    issues = [{"query": "Q1", "check": "duckdb", "reason": "mismatch"}, REFERENCE_LIMITATION]
    assert match(issues, "Q1", "duckdb", "Found 1 mismatch(es)", "cpu", 10)["reason"] == "mismatch"
    assert match(issues, "Q1", "duckdb", "DuckDB reference error: no such function", "cpu", 10, True) is not None
    assert match(issues[:1], "Q1", "duckdb", "DuckDB reference error: no such function", "cpu", 10, True) is None
    assert match(issues[1:], "Q1", "duckdb", "no such function", "cpu", 10) is None
    assert match(issues[1:], "Q1", "duckdb", "DuckDB reference timeout: ", "cpu", 10, True) is None

    rec = _record("Q1", {"execution": {"status": "passed"}, "duckdb": {"status": "passed"}})
    run_tpc_havoc._classify_failures(rec, [REFERENCE_LIMITATION], "cpu", 10)
    assert rec["unexpected_passes"] == ["DuckDB lacks f()"]


@pytest.mark.parametrize("check", ["execution", "base", "any"])
def test_reference_unavailable_needs_a_reference_check(tmp_path, check):
    path = tmp_path / "known_issues.yaml"
    path.write_text(json.dumps({"known_issues": [{**REFERENCE_LIMITATION, "check": check}]}))
    with pytest.raises(ValueError, match="reference_unavailable"):
        run_tpc_havoc.load_known_issues(path)


class _FakePresto:
    def __init__(self, args):
        pass

    def preflight(self):
        return []

    def run(self, sql):
        return {"status": "ok", "rows": [[1]], "columns": ["x"], "types": ["bigint"], "wall_time_s": 0.0}


class _FailingDuckDB:
    def __init__(self, *args):
        pass

    def run(self, query):
        return {"status": "error", "error_name": "BinderException", "error_message": "no such function f"}


@pytest.fixture
def run_q1(tmp_path, monkeypatch):
    """Runs Q1 against a fake Presto (and a DuckDB that always fails); returns (exit code, summary.json, summary.md)."""
    query = havoc_queries.HavocQuery("Q1", 1, None, "TPC-H base query", {"presto": "SELECT 1", "duckdb": "SELECT 1"})
    monkeypatch.setattr(havoc_queries, "generate_queries", lambda scale_factor, dialects: {"Q1": query})
    monkeypatch.setattr(havoc_queries, "benchbox_version", dict)
    monkeypatch.setattr(run_tpc_havoc, "PrestoRunner", _FakePresto)
    monkeypatch.setattr(run_tpc_havoc, "DuckDBReference", _FailingDuckDB)
    runs = itertools.count()

    def run(*argv, known_issues=()):
        out = tmp_path / f"out{next(runs)}"
        issues_file = tmp_path / "known_issues.yaml"
        issues_file.write_text(json.dumps({"known_issues": list(known_issues)}))
        args = ["-s", "tpch_sf10", "-e", "cpu", "-o", str(out), "--known-issues", str(issues_file), *argv]
        code = run_tpc_havoc.run(run_tpc_havoc.parse_args(args))
        return code, json.loads((out / "summary.json").read_text()), (out / "summary.md").read_text()

    return run


def test_run_without_requested_reference_is_unchanged(run_q1):
    code, summary, markdown = run_q1()
    assert code == 0 and summary["incomplete"] == [] and summary["totals"]["incomplete_queries"] == 0
    assert "did not run" not in markdown and "No new failures" in markdown


def test_run_fails_when_requested_duckdb_reference_is_missing(run_q1, tmp_path):
    code, summary, markdown = run_q1("--duckdb-data-dir", str(tmp_path))
    assert code == 1
    totals = summary["totals"]
    assert (totals["new_failures"], totals["new_incomplete"], totals["incomplete_queries"]) == (0, 1, 1)
    assert totals["checks"]["duckdb"]["unavailable"] == 1
    [entry] = summary["incomplete"]
    assert entry["query_id"] == "Q1" and entry["check"] == "duckdb" and not entry["known"]
    assert entry["message"].startswith("DuckDB reference error: no such function f")
    assert "**1 query not compared with a requested reference**" in markdown
    assert "- [NEW, duckdb] DuckDB reference error: no such function f: cpu: Q1" in markdown
    assert "No new failures" not in markdown


def test_run_allows_and_reports_known_reference_limitation(run_q1, tmp_path):
    code, summary, markdown = run_q1("--duckdb-data-dir", str(tmp_path), known_issues=[REFERENCE_LIMITATION])
    assert code == 0
    assert (summary["totals"]["new_incomplete"], summary["totals"]["known_incomplete"]) == (0, 1)
    assert summary["incomplete"][0]["known"] and summary["incomplete"][0]["known_issue"] == "DuckDB lacks f()"
    assert "- [known, duckdb] DuckDB lacks f(): cpu: Q1" in markdown and "No new failures" in markdown
    assert run_q1("--duckdb-data-dir", str(tmp_path), "--fail-on-any", known_issues=[REFERENCE_LIMITATION])[0] == 1


def test_run_mismatch_known_issue_does_not_cover_missing_reference(run_q1, tmp_path):
    mismatch_only = {"query": "Q1", "check": "duckdb", "reason": "rounding"}
    assert run_q1("--duckdb-data-dir", str(tmp_path), known_issues=[mismatch_only])[0] == 1


@pytest.mark.parametrize(
    ("reference_queries", "message"),
    [([{"query_id": "Q1", "status": "error"}], "reference run status error"), ([], "Q1 not in reference run")],
)
def test_run_fails_when_reference_run_result_is_missing(run_q1, tmp_path, reference_queries, message):
    reference_dir = tmp_path / "cpu"
    reference_dir.mkdir()
    (reference_dir / "summary.json").write_text(json.dumps({"queries": reference_queries}))
    code, summary, _ = run_q1("--reference-dir", str(reference_dir))
    assert code == 1
    assert summary["incomplete"] == [
        {"query_id": "Q1", "check": "reference", "known": False, "message": message, "known_issue": None}
    ]


CUDF_LOG = """\
W1 OperatorAdapters.cpp:224] Validation failed at function: canRunOnGPU, reason: Operation is not supported in cuDF \
execution: FilterProject projections cannot be evaluated by cuDF, PlanNode id: 2
W2 ExpressionEvaluator.cpp:336] Validation failed at function: canBeEvaluatedByCudf, reason: Operation is not \
supported in cuDF execution: switch(presto.default.eq("a",1),1,0)
W3 ToCudf.cpp:236] Replacement Failed Operator: FilterProject[2] 2
"""


def test_extract_worker_reason_prefers_expression_then_operator():
    lines = CUDF_LOG.splitlines()
    assert run_tpc_havoc.extract_worker_reason(CUDF_LOG) == 'switch(presto.default.eq("a",1),1,0)'
    assert run_tpc_havoc.extract_worker_reason(lines[0]) == "FilterProject projections cannot be evaluated by cuDF"
    assert run_tpc_havoc.extract_worker_reason(lines[2]) == "FilterProject operator cannot run on cuDF"
    assert run_tpc_havoc.extract_worker_reason("I1 Unsupported expression by AST: x") is None


@pytest.mark.parametrize(
    ("reason", "category"),
    [
        ('switch(presto.default.eq("a",1),1,0)', "multi-branch CASE (switch) expression not supported"),
        ("0.0000", "decimal constant expression not supported"),
        ('presto.default.element_at({1 => 1},"p_size")', "element_at() not supported"),
        ("avg does not support input type DECIMAL(15, 2)", "avg does not support input type DECIMAL(15, 2)"),
    ],
)
def test_worker_reason_category(reason, category):
    assert run_tpc_havoc.worker_reason_category(reason) == f"velox-cudf: {category}"


def test_worker_log_tail_reads_only_lines_logged_after_mark(tmp_path):
    log = tmp_path / "worker_0.log"
    log.write_text("Validation failed at function: canRunOnGPU, reason: earlier query\n")
    tail = run_tpc_havoc.WorkerLogTail(str(tmp_path / "worker_*.log"))
    tail.mark()
    assert tail.reason(wait_s=0) is None
    with log.open("a") as fh:
        fh.write("Validation failed at function: canRunOnGPU, reason: this query, PlanNode id: 7\n")
    assert tail.reason(wait_s=0) == "this query"
    assert run_tpc_havoc.WorkerLogTail(None).reason() is None


def test_summary_counts_skipped_queries_and_groups_failures_by_reason(monkeypatch):
    monkeypatch.setattr(havoc_queries, "benchbox_version", dict)
    skipped = {"query_id": "Q2", "status": "skipped", "checks": {}}
    error = {"query_id": "Q2_V7", "status": "error", "error_name": "SYNTAX_ERROR", "error_message": "line 1:26: x"}
    error["checks"] = {"execution": {"status": "failed", "message": "x"}}
    for record in (skipped, error):
        run_tpc_havoc._classify_failures(record, [], "cpu", 10)
    args = run_tpc_havoc.parse_args(["--schema-name", "tpch_sf10"])
    now = datetime.datetime.now(datetime.timezone.utc)
    summary = run_tpc_havoc._build_summary(args, [skipped, error], 10.0, now, Path("."), ["presto"])
    assert summary["totals"]["skipped"] == 1 and summary["totals"]["new_failures"] == 1
    group = {"check": "execution", "label": "SYNTAX_ERROR: line N:N: x", "count": 1, "queries": ["Q2_V7"]}
    assert summary["failure_groups"] == [group]


def _failed(query_id, check="execution", known=None, **fields):
    """A classified record whose only failure is ``check`` (a known issue if ``known`` is its reason)."""
    record = {"query_id": query_id, "status": "error" if check == "execution" else "ok", **fields}
    record["checks"] = {check: {"status": "failed", "message": f"{check} failed\ndetails", "known_issue": known}}
    record.update(failures=[{"check": check, "known": known is not None}], has_new_failure=known is None)
    return record


def _summary_run(label, engine, records, fixed=()):
    queries = [{"query_id": "Q1", "status": "ok", "checks": {}, "failures": [], "has_new_failure": False}, *records]
    unexpected = [{"query_id": q, "known_issue": "x"} for q in fixed]
    return {
        "label": label,
        "engine": engine,
        "dir": Path("/nonexistent"),
        "connection": {"schema": "tpch_sf10"},
        "queries": queries,
        "unexpected_passes": unexpected,
    }


DIALECT = _failed("Q1_V7", known="Presto: dialect", error_name="SYNTAX_ERROR", error_message="line 1:62: list")
CASE = _failed(
    "Q1_V10",
    error_name="GENERIC_INTERNAL_ERROR",
    error_message="!isPureCpuOperator Replacement with cuDF operator failed",
    worker_reason="switch(x)",
    worker_reason_category="velox-cudf: switch",
)


def test_failure_label_prefers_known_reason_then_worker_reason():
    label = nightly_summary.failure_label
    assert label(DIALECT, "execution") == "Presto: dialect"
    assert label(CASE, "execution") == "velox-cudf: switch"
    assert label(_failed("Q2", error_name="E", error_message="line 1:2: x\nmore"), "execution") == "E: line N:N: x"
    cudf_error = "failed for [plan node ID: 2004.0]: CUDF failure at: /build/cudf/copy.cu:388: Both inputs differ"
    expected = "E: failed for [plan node ID: N]: CUDF failure at: copy.cu:N: Both inputs differ"
    assert label(_failed("Q9_V10", error_name="E", error_message=cudf_error), "execution") == expected
    assert label(_failed("Q3_V1", check="duckdb"), "duckdb") == "Wrong result vs duckdb"


def test_nightly_summary_groups_new_failures_first():
    runs = [_summary_run("CPU", "cpu", [DIALECT]), _summary_run("GPU", "gpu-no-fallback", [DIALECT, CASE])]
    groups = nightly_summary.group_failures(runs)
    assert [(g["label"], g["new"]) for g in groups] == [("velox-cudf: switch", True), ("Presto: dialect", False)]
    assert dict(groups[1]["engines"]) == {"CPU": ["Q1_V7"], "GPU": ["Q1_V7"]}
    markdown = nightly_summary.render_markdown(runs, "TPC-Havoc SF10")
    assert "| GPU | 1 / 3 | 0 | 2 | **1** | 1 |" in markdown and "**1 query with new failures.**" in markdown
    assert markdown.index("1. [NEW, error] velox-cudf: switch") < markdown.index("2. [known, error] Presto: dialect")
    assert "- CPU, GPU: Q1_V7" in markdown and "- Worker log: `switch(x)`" in markdown


def test_nightly_summary_slack_lists_only_what_needs_action():
    runs = [_summary_run("CPU", "cpu", [DIALECT], fixed=["Q16_V6"]), _summary_run("GPU", "gpu-no-fallback", [CASE])]
    runs.append({"label": "GPU2", "missing": True, "queries": []})
    text = nightly_summary.render_slack(runs, "TPC-Havoc <SF10>", "https://ci/run")
    assert text.startswith(":red_circle: *TPC-Havoc &lt;SF10&gt;* | <https://ci/run|run summary>")
    assert "*No results from GPU2*" in text and "GPU2  no results" in text
    assert (
        "• velox-cudf: switch (GPU: Q1_V10)\n   repro: `presto/scripts/start_native_gpu_presto.sh --no-cpu-fallback && "
        "presto/scripts/run_tpc_havoc.sh -s tpch_sf10 -e gpu-no-fallback -q Q1_V10`" in text
    )
    assert "Presto: dialect" not in text and "Known issues: 1 reason," in text
    assert "*Known issues now passing (remove from known_issues.yaml):* Q16_V6 (CPU)" in text


def test_nightly_summary_slack_flags_new_missing_reference():
    unavailable = {"status": "unavailable", "message": "DuckDB reference timeout: x", "known_issue": None}
    record = {"query_id": "Q3", "status": "ok", "checks": {"duckdb": unavailable}, "failures": []}
    record.update(incomplete=[{"check": "duckdb", "known": False}], has_new_incomplete=True)
    text = nightly_summary.render_slack([_summary_run("GPU", "gpu", [record])], "TPC-Havoc")
    assert text.startswith(":red_circle:") and "No new failures" not in text
    assert "• duckdb: DuckDB reference timeout: x (GPU: Q3)" in text

    record.update(incomplete=[{"check": "duckdb", "known": True}], has_new_incomplete=False)
    assert nightly_summary.render_slack([_summary_run("GPU", "gpu", [record])], "TPC-Havoc").startswith(
        ":white_check_mark:"
    )


def test_nightly_summary_main_writes_step_summary_and_slack_payload(tmp_path, monkeypatch):
    run_dir = tmp_path / "cpu"
    run_dir.mkdir()
    (run_dir / "summary.json").write_text(json.dumps({**_summary_run("x", "cpu", [DIALECT]), "dir": None}))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "step.md"))
    argv = ["--run", f"CPU={run_dir}", "--run", f"GPU={tmp_path / 'gpu'}", "--slack-payload", str(tmp_path / "s.json")]
    assert nightly_summary.main(argv) == 0
    step = (tmp_path / "step.md").read_text()
    assert "| CPU | 1 / 2 | 0 | 1 | 0 | 1 |" in step and "| GPU | no results |" in step
    payload = json.loads((tmp_path / "s.json").read_text())
    assert payload["text"].startswith(":red_circle:") and payload["blocks"]
