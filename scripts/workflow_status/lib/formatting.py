#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""OutputBuffer, emoji constants, job table builder, and failure detail renderer."""

from __future__ import annotations

import io
import json
import sys
from collections import Counter
from datetime import datetime

from . import slack as slack_mod
from .logs import strip_code_fences
from .sources import link_analysis

# ---- Emoji constants -------------------------------------------------------

EMOJI_DASH = "\u2796"  # heavy minus sign
EMOJI_HOURGLASS = "\u23f3"  # ⏳ hourglass
EMOJI_CHECK = "\u2705"  # ✅ check mark
EMOJI_CROSS = "\u274c"  # ❌ cross mark

# Rule drawn between consecutive failures inside one job.  A visible character
# (not a blank line) is required: Slack strips leading/trailing whitespace when
# the report is split into blocks, so a blank separator would disappear.
GROUP_RULE = "\u2508" * 30  # ┈┈┈…


def status_emoji(conclusion: str, status: str = "completed") -> str:
    """Map a job conclusion / status to an emoji."""
    if status != "completed":
        return EMOJI_HOURGLASS
    c = conclusion.lower()
    if c == "success":
        return EMOJI_CHECK
    if c == "skipped":
        return EMOJI_DASH
    if c in ("failure", "cancelled", "timed_out"):
        return EMOJI_CROSS
    return EMOJI_DASH


# ---- Concise channel summary -----------------------------------------------


def escape_slack(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def build_run_summary(
    run: dict,
    jobs: list[dict],
    failure_groups: list[list[dict]],
    titles: list[str] | None = None,
    analyze_cause: bool = True,
) -> str:
    """Render the run result and a numbered failure-group index."""
    status = run.get("status", "unknown")
    conclusion = run.get("conclusion") or status
    name = escape_slack(run.get("workflowName", "unknown"))
    result = {"success": "succeeded", "failure": "failed", "cancelled": "was cancelled"}.get(
        conclusion, f"is {escape_slack(conclusion)}"
    )
    counts = Counter(
        (job.get("conclusion") or "unknown") if job.get("status") == "completed" else "in progress" for job in jobs
    )
    passed = counts.get("success", 0)
    percentage = round(100 * passed / len(jobs)) if jobs else 0
    duration = "[unknown]"
    if status == "completed":
        try:
            seconds = max(
                0,
                int(
                    (
                        datetime.fromisoformat(run["updatedAt"].replace("Z", "+00:00"))
                        - datetime.fromisoformat(run["startedAt"].replace("Z", "+00:00"))
                    ).total_seconds()
                ),
            )
            hours, remainder = divmod(seconds, 3600)
            minutes, seconds = divmod(remainder, 60)
            duration = f"{hours}h {minutes}m {seconds}s"
        except (KeyError, ValueError, TypeError):
            pass
    run_url = run.get("url", "")
    run_id = run.get("databaseId") or run_url.rstrip("/").rsplit("/", 1)[-1]
    run_link = f" <{run_url}|run {escape_slack(str(run_id))}>" if run_url else ""
    timing = f" in {duration}" if status == "completed" else ""
    icon = "🟩" if conclusion == "success" else "🟥" if status == "completed" else "⏳"
    lines = [f"{name}{run_link} {result}{timing}.", f"{icon} Pass: {passed}/{len(jobs)} ({percentage}%)"]
    other_counts = [f"{count} {label}" for label, count in sorted(counts.items()) if label != "success"]
    if other_counts:
        lines[-1] += " | " + " · ".join(other_counts)
    if failure_groups:
        label = "AI failure analysis" if analyze_cause else "Failure summary"
        run_number = f" #{run['number']}" if run.get("number") else ""
        group_count = len(failure_groups)
        failed_count = sum(map(len, failure_groups))
        lines.extend(
            [
                "",
                f"🚨 *{label} — workflow run{run_number}*",
                f"{group_count} failure {'group' if group_count == 1 else 'groups'} covering "
                f"{failed_count} failed {'job' if failed_count == 1 else 'jobs'}.",
                "",
            ]
        )
        for idx, group in enumerate(failure_groups[:10], 1):
            title = (
                titles[idx - 1] if titles and idx <= len(titles) else f"Failure in {group[0].get('name', 'unknown')}"
            )
            title = escape_slack(" ".join(title.split())[:120])
            count = len(group)
            lines.append(f"{idx}. {title} · {count} {'job' if count == 1 else 'jobs'}")
        if len(failure_groups) > 10:
            lines.append(f"…and {len(failure_groups) - 10} more groups in the thread.")
    return "\n".join(lines)


def format_failure_reply(
    idx: int,
    title: str,
    jobs: list[dict],
    stacktraces: list[tuple[str, str, str]],
    related_items: str,
    run_url: str,
    analyze_cause: bool,
    analyze_fix: bool,
    source_refs: dict[str, str] | None = None,
) -> str:
    """Render a failure group with Explanation, Evidence, and Jobs."""
    count = len(jobs)
    source_refs = source_refs or {}
    lines = [f"*{idx}. {link_analysis(title, source_refs)}* — {count} {'job' if count == 1 else 'jobs'}"]
    explanations = [link_analysis(cause, source_refs) for _, cause, _ in stacktraces if cause] if analyze_cause else []
    lines.append(
        "*Explanation:* "
        + ("\n".join(explanations) or "Failure analysis unavailable; inspect the evidence and linked jobs.")
    )
    lines.append("*Evidence:*")
    evidence = [escape_slack(strip_code_fences(st).strip()) for st, _, _ in stacktraces if st.strip()]
    lines.extend(["```", "\n".join(evidence) or "(no logs available)", "```", "*Jobs:*"])
    for job in jobs:
        name = escape_slack(job.get("name", "unknown"))
        job_id = job.get("databaseId")
        lines.append(f"• <{run_url}/job/{job_id}|{name}>" if job_id and run_url else f"• {name}")
    fixes = (
        [link_analysis(fix, source_refs) for _, _, fix in stacktraces if fix] if analyze_cause and analyze_fix else []
    )
    if fixes:
        lines.append("*Suggested fix / investigation:* " + "\n".join(fixes))
    if related_items:
        lines.extend(["*Related issues/PRs:*", related_items])
    # Links inside a fenced stacktrace would display literally; list them separately.
    evidence_text = "\n".join(st for st, _, _ in stacktraces)
    cited = {}
    for reference, url in source_refs.items():
        if reference in evidence_text:
            label = reference.rsplit("/", 1)[-1]
            cited.setdefault(url, label)
    if cited:
        lines.append("*Source:*")
        lines.extend(f"• <{url}|{escape_slack(label)}>" for url, label in cited.items())
    return "\n".join(lines)


# ---- OutputBuffer ----------------------------------------------------------


class OutputBuffer:
    """Collects mrkdwn output lines."""

    def __init__(self) -> None:
        self._lines: list[str] = []

    def print(self, *args, **kwargs) -> None:
        buf = io.StringIO()
        print(*args, file=buf, **kwargs)
        self._lines.append(buf.getvalue())

    def text(self) -> str:
        return "".join(self._lines)

    def flush_to_stdout(self) -> None:
        sys.stdout.write(self.text())
        sys.stdout.flush()

    def flush_to_file(self, path: str) -> None:
        """Write a Slack Block Kit JSON payload to *path*."""
        payload = slack_mod.build_payload(self.text())
        with open(path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
        block_count = len(payload.get("blocks", []))
        print(f"Wrote {path} ({block_count} Slack blocks)", file=sys.stderr)


# ---- Job sorting / grouping ------------------------------------------------

_VARIANT_ORDER = {"upstream": 0, "staging": 1, "pinned": 2}
_PHASE_ORDER = {
    "resolve-commits": 0,
    "velox-build": 1,
    "presto-build": 1,
    "velox-test": 2,
    "presto-test": 2,
    "velox-benchmark": 3,
    "presto-benchmark": 3,
}
_SUBPHASE_ORDER = {
    "resolve-commits": 0,
    "resolve-inputs": 0,
    "velox-deps": 1,
    "presto-deps": 1,
    "merge-manifests": 2,
    "velox-build": 3,
    "presto-build": 3,
    "presto-coordinator": 3,
    "test-velox-cpu": 4,
    "test-presto-smoke": 4,
    "test-velox-gpu": 5,
    "integration-test": 5,
    "benchmark-velox-gpu": 6,
}


def _parse_job_key(name: str) -> tuple[str, str, str]:
    """Extract (variant, phase, subphase) from a job name.

    Job names follow ``variant / phase / subphase (matrix...)``
    or ``variant / standalone-job``.
    """
    parts = [p.strip() for p in name.split(" / ")]
    variant = parts[0] if parts else ""
    phase = parts[1] if len(parts) > 1 else parts[0] if parts else ""
    subphase = parts[2].split("(")[0].strip() if len(parts) > 2 else phase
    return variant, phase, subphase


def _job_sort_key(job: dict) -> tuple[int, int, int, str]:
    name = job.get("name", "")
    variant, phase, subphase = _parse_job_key(name)
    return (
        _VARIANT_ORDER.get(variant, 99),
        _PHASE_ORDER.get(phase, 99),
        _SUBPHASE_ORDER.get(subphase, 99),
        name,
    )


# ---- Job status table ------------------------------------------------------


def build_job_table(jobs: list[dict]) -> list[str]:
    """Build a monospace table showing every job in a run.

    Jobs are sorted by variant → phase → subphase with divider rows
    between variant groups and between phase groups.  Column widths
    are computed dynamically so nothing is truncated.
    """
    sorted_jobs = sorted(jobs, key=_job_sort_key)

    name_w = max((len(j.get("name", "unknown")) for j in sorted_jobs), default=20)
    name_w = max(name_w, 3)  # minimum
    status_w = 12

    def hdr_sep() -> str:
        return f"|{'':->5}|{'':->{name_w + 2}}|{'':->{status_w + 2}}|"

    lines: list[str] = []
    lines.append(f"| {'NO':>3} | {'Job':<{name_w}} | {'Status':<{status_w}} |")
    lines.append(hdr_sep())

    prev_variant = ""
    prev_phase = ""

    for i, job in enumerate(sorted_jobs, 1):
        name = job.get("name", "unknown")
        conclusion = job.get("conclusion", "")
        status = job.get("status", "")
        emoji = status_emoji(conclusion, status)
        display_status = f"{emoji} {conclusion or status}"

        variant, phase, _ = _parse_job_key(name)

        if prev_variant and variant != prev_variant:
            lines.append(hdr_sep())
        elif prev_phase and phase != prev_phase and variant == prev_variant:
            lines.append(hdr_sep())

        prev_variant = variant
        prev_phase = phase

        lines.append(f"| {i:>3} | {name:<{name_w}} | {display_status:<{status_w}} |")

    return lines


# ---- Failure detail renderer -----------------------------------------------


def format_failure_detail(
    idx: int,
    job: dict,
    failed_steps: list[dict],
    stacktraces: list[tuple[str, str, str]],
    related_items: str,
    duplicates: list[dict] | None = None,
    run_url: str = "",
    analyze_cause: bool = True,
    analyze_fix: bool = True,
) -> str:
    """Render a single failure entry as mrkdwn text.

    Parameters
    ----------
    idx : display index (1-based)
    job : the representative job dict
    failed_steps : list of failed step dicts
    stacktraces : list of ``(stacktrace, cause, fix)`` tuples (one per block group)
    related_items : pre-formatted mrkdwn for related GH issues/PRs
    duplicates : jobs with the same error as *job* (shown as "Same error" links)
    run_url : workflow run URL (for building per-job deep links)
    analyze_cause : whether cause analysis was performed
    analyze_fix : whether fix suggestions were generated
    """
    out = OutputBuffer()
    job_name = job.get("name", "unknown")
    conclusion = job.get("conclusion", "unknown")

    out.print()
    out.print(f"*{idx}. {job_name}*")
    out.print(f"\u2022 *Conclusion:* {conclusion}")

    for s in failed_steps:
        out.print(f"\u25aa\ufe0e Step: {s.get('name', '?')} ({s.get('conclusion', 'unknown')})")

    n_groups = len(stacktraces)
    for gidx, (st, cause, fix) in enumerate(stacktraces):
        suffix = f" {gidx + 1}/{n_groups}" if n_groups > 1 else ""
        # Strip any fences around the stacktrace; nesting them
        # inside our own fence renders an empty code block and pushes the real
        # stacktrace outside it.
        body = [ln for ln in strip_code_fences(st).splitlines()[:5] if ln.strip()]
        if not body:
            body = ["(no stacktrace available)"]

        out.print(f"*Stacktrace{suffix}:*")
        out.print("```")
        for line in body:
            out.print(line)
        out.print("```")

        if analyze_cause:
            out.print(f"*Cause:* _{cause or 'Unable to determine cause'}_")
            if analyze_fix:
                out.print(f"*Fix:* _{fix or 'Pending investigation'}_")

        if gidx < n_groups - 1:
            out.print(GROUP_RULE)

    if related_items:
        out.print()
        out.print("*Related issues/PRs (last 7 days):*")
        out.print(related_items)

    if duplicates:
        out.print()
        out.print("_Same error also appears in:_")
        for dup in duplicates:
            dup_name = dup.get("name", "unknown")
            dup_job_id = dup.get("databaseId", "")
            if dup_job_id and run_url:
                dup_url = f"{run_url}/job/{dup_job_id}"
                out.print(f"\u2022 `{dup_name}` \u2192 {dup_url}")
            else:
                out.print(f"\u2022 `{dup_name}`")

    return out.text()
