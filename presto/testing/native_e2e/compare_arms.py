#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Attribute results of the three-arm upstream-suite run (presto/scripts/run_native_e2e_3arm.sh).

    <root>/control/     cuDF off                    Prestissimo baseline
    <root>/gpu/         cuDF on, fallback on        what a user gets
    <root>/gpu-strict/  cuDF on, fallback off       what runs fully on GPU

Per test method, from its pass / fail / skip state in each arm (first match wins):
    incomplete          no report from some arm              -> the arm exited before
                                                                writing one, or was not run
    skipped             skipped in some arm                  -> no result to attribute
    fails in both       fails in gpu AND control             -> not attributable to the
                                                                GPU; Prestissimo gap or
                                                                harness problem, NOT a
                                                                GPU bug
    GPU failure         passes in control, fails in gpu      -> fails even with CPU fallback allowed
    fails only in control  passes in gpu, fails in control
    needs CPU fallback  passes in gpu, fails in gpu-strict   -> some operator has no GPU
                                                                path yet (coverage gap)
    runs fully on GPU   passes in every arm                  -> no CPU operator besides
                                                                the remote exchanges the
                                                                test plugin keeps on CPU

Headline metric: parity = passing(gpu) / passing(control), over the suites with a
report from both arms. A skipped test is never a pass.

The worker logs saved next to each suite log give the per-operator fallback
histogram for the gpu arm, from the cuDF driver adapter's `Replacement Failed
Operator:` warnings, and the reasons from the `Replacement Failed Reason:` line
that follows each one where the worker logs it.

    python3 presto/testing/native_e2e/compare_arms.py --root <results dir> [--json out.json]
"""

from __future__ import annotations

import argparse
import collections
import gzip
import json
import pathlib
import re
import sys
import xml.etree.ElementTree as ET

# Bump when the JSON layout changes.
SCHEMA_VERSION = 3

ROOT = None  # --root is required
ARMS = ("control", "gpu", "gpu-strict")
# Same names and precedence as classify() in viewer.html, so both report the same counts.
CATEGORIES = ("incomplete", "skip", "both", "gpu-specific", "control-only", "fallback", "fully-gpu")
# A test name that repeats within one report keeps its worst status.
SEVERITY = {"pass": 0, "skip": 1, "fail": 2}

# Velox ToCudf.cpp warns with these, in this order and from one thread, for
# every operator left on the CPU without an adapter that keeps it there.
# Workers that predate the reason line log only the operator.
FAILED_OPERATOR_LINE = re.compile(r"Replacement Failed Operator: (\w+)\[")
FAILED_REASON_LINE = re.compile(r"Replacement Failed Reason: (.*)")
# Thread id in the glog prefix ("W20261207 11:52:15.123456   220 ToCudf.cpp:333] "),
# which pairs a reason with its operator when drivers interleave.
GLOG_THREAD = re.compile(r"^[IWEF]\d{4,8} [\d:.]+\s+(\d+) ")


# Data-provider tests carry their arguments in the test name, e.g.
# "testSemiJoin[Session{queryId=2026..., startTime=...}](2)"; the arguments carry
# per-run ids, so keep only the method and invocation index.
PARAMS = re.compile(r"\[.*\]", re.DOTALL)


def case_status(case: ET.Element) -> str:
    """pass, fail (a <failure> or <error> child) or skip (a <skipped> child) for one <testcase>."""
    if case.find("failure") is not None or case.find("error") is not None:
        return "fail"
    if case.find("skipped") is not None:
        return "skip"
    return "pass"


def parse_report(xml: pathlib.Path) -> dict[str, dict] | None:
    """{test: {"status": pass|fail|skip, "time": seconds}} from one suite's Surefire XML.

    Returns None when there is no readable report: the suite then has no result in that arm,
    which is incomplete coverage rather than a pass. The XML names every invocation, so a method
    that fails for several data-provider rows counts once per row, as in Surefire's own
    "Tests run" line.
    """
    if not xml.exists():
        return None
    try:
        cases = ET.parse(xml).getroot().iter("testcase")
    except ET.ParseError:
        return None
    tests: dict[str, dict] = {}
    for case in cases:
        name = PARAMS.sub("", case.get("name", ""))
        if not name:
            continue
        status = case_status(case)
        entry = tests.setdefault(name, {"status": status, "time": 0.0})
        if SEVERITY[status] > SEVERITY[entry["status"]]:
            entry["status"] = status
        entry["time"] += float(case.get("time") or 0)
    return tests


def classify(statuses: dict) -> str:
    """One test's category (see CATEGORIES) from its status per arm; a missing arm means no report."""
    c, g, st = (statuses.get(arm) for arm in ARMS)
    if None in (c, g, st):
        return "incomplete"
    if "skip" in (c, g, st):
        return "skip"
    if g == "fail":
        return "both" if c == "fail" else "gpu-specific"
    if c == "fail":
        return "control-only"
    return "fallback" if st == "fail" else "fully-gpu"


def analyze_suite(root: pathlib.Path, suite: str) -> dict:
    """Per-arm totals, per-test categories and parity for one suite.

    "tests" ({test: {arm: pass|fail|skip, "time": {arm: seconds}}}) is what the viewer renders
    from when it loads a run's summary.json instead of the (much larger) XML; the XML is fetched
    only for a drill-down.
    """
    reports = {arm: parse_report(root / arm / f"{suite}.surefire.xml") for arm in ARMS}
    tests: dict[str, dict] = {}
    for arm, report in reports.items():
        for name, result in (report or {}).items():
            entry = tests.setdefault(name, {"time": {}})
            entry[arm] = result["status"]
            entry["time"][arm] = round(result["time"], 3)
    tests = dict(sorted(tests.items()))
    by_category: dict[str, list[str]] = {cat: [] for cat in CATEGORIES}
    for name, entry in tests.items():
        by_category[classify(entry)].append(name)

    # "run" counts executed tests: passes plus failures, never skips.
    totals: dict[str, dict] = {}
    for arm, report in reports.items():
        if report is None:
            totals[arm] = {}
            continue
        n = collections.Counter(result["status"] for result in report.values())
        totals[arm] = {"run": n["pass"] + n["fail"], "pass": n["pass"], "fail": n["fail"], "skip": n["skip"]}
    parity = None
    if totals["control"] and totals["gpu"] and totals["control"]["pass"]:
        parity = totals["gpu"]["pass"] / totals["control"]["pass"]

    def named(arm: str, status: str) -> list[str]:
        return sorted(name for name, result in (reports[arm] or {}).items() if result["status"] == status)

    operators, reasons = fallback_histogram(root / "gpu" / f"{suite}.worker")
    return {
        "test_count": len(tests),
        "missing_reports": [arm for arm in ARMS if reports[arm] is None],
        "totals": totals,
        "failures": {arm: named(arm, "fail") for arm in ARMS},
        "skipped": {arm: named(arm, "skip") for arm in ARMS},
        "classes": {cat: len(names) for cat, names in by_category.items()},
        "gpu_specific": by_category["gpu-specific"],
        "fails_in_both": by_category["both"],
        "control_only": by_category["control-only"],
        "fully_on_gpu": len(by_category["fully-gpu"]),
        "fallback_dependent": by_category["fallback"],
        "incomplete": by_category["incomplete"],
        "parity": parity,
        "fallback_operators": dict(operators.most_common()),
        "fallback_reasons": {op: dict(reasons[op].most_common()) for op, _ in operators.most_common() if op in reasons},
        "tests": tests,
    }


def fallback_histogram(worker_dir: pathlib.Path) -> tuple[collections.Counter, dict[str, collections.Counter]]:
    """(operators left on the CPU, {operator: reasons}) counted over a suite's worker logs."""
    operators: collections.Counter = collections.Counter()
    reasons: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    if not worker_dir.exists():
        return operators, reasons
    for f in sorted(worker_dir.iterdir()):
        opener = gzip.open if f.suffix == ".gz" else open
        pending: dict[str, str] = {}  # thread id -> operator awaiting its reason
        with opener(f, "rt", errors="replace") as fh:
            for line in fh:
                thread = GLOG_THREAD.match(line)
                key = thread.group(1) if thread else ""
                if m := FAILED_OPERATOR_LINE.search(line):
                    operators[m.group(1)] += 1
                    pending[key] = m.group(1)
                elif (m := FAILED_REASON_LINE.search(line)) and key in pending:
                    reasons[pending.pop(key)][m.group(1).strip()] += 1
    return operators, reasons


def parse_provenance(path: pathlib.Path) -> dict:
    """PROVENANCE.txt: 'key: value' lines plus 'label=value' lines from docker."""
    prov: dict = {}
    if not path.exists():
        return prov
    for line in path.read_text().splitlines():
        if ": " in line:
            key, value = line.split(": ", 1)
        elif "=" in line:
            key, value = line.split("=", 1)
        else:
            continue
        prov[key.strip()] = value.strip()
    return prov


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", type=pathlib.Path, required=True, help="results dir written by run_native_e2e_3arm.sh")
    ap.add_argument("--json", type=pathlib.Path, help="also write a machine-readable summary")
    args = ap.parse_args(argv)
    root: pathlib.Path = args.root

    suites = sorted({p.stem for arm in ARMS for p in (root / arm).glob("*.log")}) if root.exists() else []
    if not suites:
        print(f"No suite logs under {root}", file=sys.stderr)
        return 1

    report: dict = {
        "schema": SCHEMA_VERSION,
        "run_id": root.name,
        "root": str(root),
        "arms": list(ARMS),
        "provenance": parse_provenance(root / "PROVENANCE.txt"),
        "suites": {},
        "totals": {},
    }
    report["started_at"] = report["provenance"].get("date", "")
    classes = collections.Counter()
    arm_totals = {arm: collections.Counter() for arm in ARMS}
    parity_pass = collections.Counter()
    test_count = 0

    hdr = (
        f"{'suite':<46} {'control':>9} {'gpu':>9} {'strict':>9}   {'GPUfail':>8} {'both':>5} {'fullGPU':>7} "
        f"{'needFB':>6} {'skip':>5} {'incompl':>7} {'parity':>7}"
    )
    print(hdr)
    print("-" * len(hdr))
    for suite in suites:
        s = analyze_suite(root, suite)
        report["suites"][suite] = s

        def cell(arm):
            t = s["totals"][arm]
            return f"{t['fail']}/{t['run']}" if t else "no report"

        n = s["classes"]
        suite_parity = f"{s['parity']:.0%}" if s["parity"] is not None else "—"
        print(
            f"{suite:<46} {cell('control'):>9} {cell('gpu'):>9} {cell('gpu-strict'):>9}   "
            f"{n['gpu-specific']:>8} {n['both']:>5} {n['fully-gpu']:>7} "
            f"{n['fallback']:>6} {n['skip']:>5} {n['incomplete']:>7} {suite_parity:>7}"
        )

        test_count += s["test_count"]
        classes.update(s["classes"])
        for arm in ARMS:
            if s["totals"][arm]:
                arm_totals[arm].update(s["totals"][arm])
            else:
                arm_totals[arm]["missing_suites"] += 1
        if s["totals"]["control"] and s["totals"]["gpu"]:
            parity_pass.update(control=s["totals"]["control"]["pass"], gpu=s["totals"]["gpu"]["pass"])

    print()
    print("=" * len(hdr))
    parity = parity_pass["gpu"] / parity_pass["control"] if parity_pass["control"] else None
    print(
        f"tests: {test_count}   fully-on-GPU {classes['fully-gpu']}   skipped in some arm {classes['skip']}   "
        f"incomplete (no report from some arm) {classes['incomplete']}"
    )
    for arm in ARMS:
        t = arm_totals[arm]
        missing = f"   no report for {t['missing_suites']} suite(s)" if t["missing_suites"] else ""
        print(f"  {arm:<11} pass {t['pass']:>5}   fail {t['fail']:>5}   skip {t['skip']:>5}{missing}")
    print(
        f"PARITY (gpu passes / control passes, suites with both reports): {parity:.1%}"
        if parity is not None
        else "PARITY: n/a"
    )
    print(f"GPU failures (pass control, fail gpu w/ fallback):  {classes['gpu-specific']}")
    print(f"Fails in all arms (Prestissimo or test issue):      {classes['both']}")
    print(f"Fails only in control (pass gpu):                   {classes['control-only']}")
    print(f"Needs CPU fallback (pass gpu, fail gpu-strict):      {classes['fallback']}")
    print("Counts are unique test methods; Surefire's 'Failures: N' counts lines.")
    print("Skipped and incomplete tests are in no other count, and never count as passes.")
    print("=" * len(hdr))
    report["totals"] = {
        "tests": test_count,
        "arms": {
            arm: {k: arm_totals[arm][k] for k in ("run", "pass", "fail", "skip", "missing_suites")} for arm in ARMS
        },
        "classes": {cat: classes[cat] for cat in CATEGORIES},
        "incomplete_suites": {
            suite: s["missing_reports"] for suite, s in report["suites"].items() if s["missing_reports"]
        },
        "parity": parity,
    }

    if skipped_arms := report["provenance"].get("skipped_arms"):
        print(f"\nArms skipped by the runner: {skipped_arms}")
    if report["totals"]["incomplete_suites"]:
        print("\nIncomplete coverage — no Surefire report (the arm exited before writing one, or was not run):")
        for suite, arms in report["totals"]["incomplete_suites"].items():
            print(f"  {suite:<44} {', '.join(arms)}")

    print("\nGPU failures — fail with cuDF on even though CPU fallback is allowed:")
    for suite in suites:
        for t in report["suites"][suite]["gpu_specific"]:
            print(f"  {suite:<44} {t}")

    print("\nNeeds CPU fallback — pass on gpu, fail on gpu-strict (operators without a GPU path):")
    for suite in suites:
        for t in report["suites"][suite]["fallback_dependent"][:8]:
            print(f"  {suite:<44} {t}")
        n = len(report["suites"][suite]["fallback_dependent"])
        if n > 8:
            print(f"  {suite:<44} … and {n - 8} more")

    print("\nOperators that fell back to CPU in the gpu arm (events per suite):")
    for suite in suites:
        ops = report["suites"][suite]["fallback_operators"]
        if ops:
            print(f"  {suite:<44} " + ", ".join(f"{k}={v}" for k, v in ops.items()))
        for op, reasons in report["suites"][suite]["fallback_reasons"].items():
            print(f"    {op}: " + "; ".join(f"{k} ({v})" for k, v in reasons.items()))

    print("\nFails in all arms — Prestissimo or test issue; not a GPU bug:")
    for suite in suites:
        b = report["suites"][suite]["fails_in_both"]
        for t in b[:5]:
            print(f"  {suite:<44} {t}")
        if len(b) > 5:
            print(f"  {suite:<44} … and {len(b) - 5} more")

    if args.json:
        args.json.write_text(json.dumps(report, indent=2))
        print(f"\nwrote {args.json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
