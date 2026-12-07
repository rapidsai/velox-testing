# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for compare_arms.py's per-test attribution, on synthetic Surefire XML."""

import gzip
import json
import xml.etree.ElementTree as ET

import pytest

from presto.testing.native_e2e import compare_arms

SUITE = "TestPrestoNativeExample"
PASS = '<testcase name="testPasses" time="0.5"/>'
SKIP = '<testcase name="testSkipped" time="0"><skipped/></testcase>'


def _write_arm(root, arm, cases):
    """One arm's suite log and, unless *cases* is None, its Surefire XML."""
    arm_dir = root / arm
    arm_dir.mkdir(parents=True, exist_ok=True)
    (arm_dir / f"{SUITE}.log").write_text("[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 1\n")
    if cases is not None:
        (arm_dir / f"{SUITE}.surefire.xml").write_text(f'<testsuite name="{SUITE}">{"".join(cases)}</testsuite>')


def _run(root, capsys):
    out_json = root / "summary.json"
    assert compare_arms.main(["--root", str(root), "--json", str(out_json)]) == 0
    return json.loads(out_json.read_text()), capsys.readouterr().out


def test_skipped_case_is_neither_a_pass_nor_fully_on_gpu(tmp_path, capsys):
    for arm in compare_arms.ARMS:
        _write_arm(tmp_path, arm, [PASS, SKIP])

    summary, out = _run(tmp_path, capsys)

    totals = summary["totals"]
    for arm in compare_arms.ARMS:
        assert totals["arms"][arm] == {"run": 1, "pass": 1, "fail": 0, "skip": 1, "missing_suites": 0}
    assert totals["classes"]["fully-gpu"] == 1
    assert totals["classes"]["skip"] == 1
    assert totals["classes"]["incomplete"] == 0
    assert totals["parity"] == 1.0
    suite = summary["suites"][SUITE]
    assert suite["fully_on_gpu"] == 1
    assert suite["skipped"] == {arm: ["testSkipped"] for arm in compare_arms.ARMS}
    assert suite["tests"]["testSkipped"]["gpu"] == "skip"
    assert "fully-on-GPU 1   skipped in some arm 1" in out


def test_missing_report_is_incomplete_coverage(tmp_path, capsys):
    _write_arm(tmp_path, "control", [PASS, SKIP])
    _write_arm(tmp_path, "gpu", [PASS, SKIP])
    _write_arm(tmp_path, "gpu-strict", None)

    summary, out = _run(tmp_path, capsys)

    suite = summary["suites"][SUITE]
    assert suite["missing_reports"] == ["gpu-strict"]
    assert suite["totals"]["gpu-strict"] == {}
    assert suite["incomplete"] == ["testPasses", "testSkipped"]
    assert suite["fully_on_gpu"] == 0
    totals = summary["totals"]
    assert totals["arms"]["gpu-strict"] == {"run": 0, "pass": 0, "fail": 0, "skip": 0, "missing_suites": 1}
    assert totals["classes"]["incomplete"] == 2
    assert sum(totals["classes"].values()) == totals["classes"]["incomplete"]
    assert totals["incomplete_suites"] == {SUITE: ["gpu-strict"]}
    assert "no report" in out
    assert f"{SUITE:<44} gpu-strict" in out


def test_skipped_arm_from_provenance_is_reported(tmp_path, capsys):
    _write_arm(tmp_path, "control", [PASS])
    _write_arm(tmp_path, "gpu", [PASS])
    (tmp_path / "PROVENANCE.txt").write_text("skipped_arms: gpu-strict (image has no plugin)\n")

    summary, out = _run(tmp_path, capsys)

    assert summary["provenance"]["skipped_arms"] == "gpu-strict (image has no plugin)"
    assert summary["suites"][SUITE]["missing_reports"] == ["gpu-strict"]
    assert "Arms skipped by the runner: gpu-strict (image has no plugin)" in out


def _write_worker_log(root, text):
    worker_dir = root / "gpu" / f"{SUITE}.worker"
    worker_dir.mkdir(parents=True, exist_ok=True)
    with gzip.open(worker_dir / "worker0.worker.0.out.gz", "wt") as fh:
        fh.write(text)


def test_fallback_histogram_counts_replacement_failures_with_reasons(tmp_path, capsys):
    for arm in compare_arms.ARMS:
        _write_arm(tmp_path, arm, [PASS])
    # Two drivers interleave; each reason belongs to the operator logged by the same thread.
    _write_worker_log(
        tmp_path,
        "W20261207 11:52:15.100000   220 ToCudf.cpp:333] Replacement Failed Operator: Window[5] 2\n"
        "W20261207 11:52:15.100001   221 ToCudf.cpp:333] Replacement Failed Operator: TopNRowNumber[7] 3\n"
        "W20261207 11:52:15.100002   220 ToCudf.cpp:334] Replacement Failed PlanNode: -- Window[5]\n"
        "W20261207 11:52:15.100003   221 ToCudf.cpp:336] Replacement Failed Reason: no cuDF adapter\n"
        "W20261207 11:52:15.100004   220 ToCudf.cpp:336] Replacement Failed Reason: declined by adapter Window\n"
        "W20261207 11:52:16.000000   220 ToCudf.cpp:333] Replacement Failed Operator: Window[9] 2\n"
        "W20261207 11:52:16.000001   220 ToCudf.cpp:336] Replacement Failed Reason: declined by adapter Window\n"
        "I20261207 11:52:16.000002    66 Other.cpp:1] Replacement Failed Reason: unpaired, ignored\n",
    )

    summary, out = _run(tmp_path, capsys)

    suite = summary["suites"][SUITE]
    assert suite["fallback_operators"] == {"Window": 2, "TopNRowNumber": 1}
    assert suite["fallback_reasons"] == {
        "Window": {"declined by adapter Window": 2},
        "TopNRowNumber": {"no cuDF adapter": 1},
    }
    assert "allowlisted_operators" not in suite
    assert "Window=2, TopNRowNumber=1" in out
    assert "    Window: declined by adapter Window (2)" in out


def test_fallback_histogram_without_reason_lines(tmp_path, capsys):
    for arm in compare_arms.ARMS:
        _write_arm(tmp_path, arm, [PASS])
    _write_worker_log(tmp_path, "W1207 11:52:15.1 220 ToCudf.cpp:276] Replacement Failed Operator: Exchange[3] 0\n")

    summary, _ = _run(tmp_path, capsys)

    assert summary["suites"][SUITE]["fallback_operators"] == {"Exchange": 1}
    assert summary["suites"][SUITE]["fallback_reasons"] == {}


def test_unreadable_report_is_incomplete_coverage(tmp_path, capsys):
    _write_arm(tmp_path, "control", [PASS])
    _write_arm(tmp_path, "gpu", [PASS])
    _write_arm(tmp_path, "gpu-strict", [PASS])
    (tmp_path / "gpu" / f"{SUITE}.surefire.xml").write_text("<testsuite><testcase name=")

    summary, _ = _run(tmp_path, capsys)

    assert summary["suites"][SUITE]["missing_reports"] == ["gpu"]
    assert summary["totals"]["parity"] is None


@pytest.mark.parametrize(
    "case, status",
    [
        ('<testcase name="t"/>', "pass"),
        ('<testcase name="t"><skipped/></testcase>', "skip"),
        ('<testcase name="t"><failure/></testcase>', "fail"),
        ('<testcase name="t"><error/></testcase>', "fail"),
        ('<testcase name="t"><skipped/><failure/></testcase>', "fail"),
    ],
)
def test_case_status(case, status):
    assert compare_arms.case_status(ET.fromstring(case)) == status


@pytest.mark.parametrize(
    "control, gpu, strict, category",
    [
        ("pass", "pass", "pass", "fully-gpu"),
        ("pass", "pass", "fail", "fallback"),
        ("pass", "fail", "fail", "gpu-specific"),
        ("fail", "fail", "pass", "both"),
        ("fail", "pass", "pass", "control-only"),
        ("pass", "skip", "pass", "skip"),
        ("pass", "pass", None, "incomplete"),
        ("skip", "pass", None, "incomplete"),
    ],
)
def test_classify(control, gpu, strict, category):
    statuses = {arm: s for arm, s in zip(compare_arms.ARMS, (control, gpu, strict)) if s is not None}
    assert compare_arms.classify(statuses) == category
