#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Workflow run status analyser.

Accepts a GitHub Actions workflow ``--run-id``, inspects every job in
that run, and generates a status table plus detailed failure analysis
(stacktrace, AI root-cause / fix, upstream issues).  Optionally sends
the report to Slack via ``--slack``.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

from lib.ai import TokenTracker, analyze_block
from lib.config import Config, load_from_args
from lib.formatting import (
    EMOJI_HOURGLASS,
    OutputBuffer,
    build_job_table,
    build_run_summary,
    format_failure_detail,
    format_failure_reply,
    status_emoji,
)
from lib.gh import detect_repo, fetch_job_log, fetch_jobs, fetch_log, fetch_run
from lib.logs import (
    extract_relevant_failures,
    filter_log_for_job,
    split_into_blocks,
)
from lib.similarity import (
    ERROR_SIMILARITY_THRESHOLD,
    compute_error_tokens,
    error_similarity,
    group_similar_blocks,
)
from lib.slack import build_report, send_report
from lib.sources import source_links
from lib.upstream import classify_repos, find_related_github_items

# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=(
            "Workflow run status analyser — inspects every job in a GitHub "
            "Actions workflow run, builds a status table, and produces detailed "
            "failure analysis (stacktrace, AI cause/fix, upstream issues/PRs)."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""\
environment variables:
  REPO=owner/repo              repo to query (default: auto-detect via gh)
  SLACK_BOT_TOKEN=token        Slack bot token with chat:write (for threaded reports)
  SLACK_CHANNEL_ID=id          Slack destination channel (required with bot token)
  SLACK_WEBHOOK_URL=url        Fallback webhook (sends summary only)
  LOG_TAIL_LINES=N             log tail lines per failure (default: 150)
  GH_RETRIES=N                 gh CLI retry count (default: 5)
  GH_RETRY_SLEEP_SECONDS=N     initial retry backoff in seconds (default: 2)
  GH_HTTP_TIMEOUT=N            gh HTTP timeout in seconds (default: 60)

  CLAUDE_BIN                   Claude CLI binary (default: claude)
  CLAUDE_MODEL                 Hub model id (default: azure/anthropic/claude-opus-5)
  ANTHROPIC_BASE_URL           Inference Hub root (default: https://inference-api.nvidia.com)
  ANTHROPIC_AUTH_TOKEN         Bearer token for Inference Hub (preferred)
  NVIDIA_API_KEY / NGC_API_KEY Fallback if ANTHROPIC_AUTH_TOKEN is unset

examples:
  python %(prog)s --run-id 23729840879
  python %(prog)s --run-id 23729840879 --claude-model <hub-model-id>
  python %(prog)s --run-id 23729840879 --slack --output report.json
  python %(prog)s --run-id 23729840879 --no-cause --no-fix
""",
    )
    p.add_argument("--run-id", type=int, required=True, help="GitHub Actions workflow run ID to analyse")
    p.add_argument("--job-id", type=int, default=None, help="analyse only this specific job ID within the run")
    p.add_argument("--repo", default="", help="GitHub repo (owner/repo). Auto-detected if omitted")
    p.add_argument("--output", default="", help="write Slack Block Kit JSON payload to this file")
    p.add_argument("--slack-report", default="", help="write parent/replies JSON for threaded Slack delivery")
    p.add_argument("--slack", action="store_true", default=False, help="send a summary and threaded details to Slack")
    p.add_argument("--print-logs", action="store_true", default=False, help="print failed log tails for each failure")
    p.add_argument("--no-cause", action="store_true", default=False, help="disable AI cause analysis")
    p.add_argument("--no-fix", action="store_true", default=False, help="disable AI fix suggestions")
    p.add_argument(
        "--anthropic-base-url",
        default="https://inference-api.nvidia.com",
        help="Inference Hub root URL (default: https://inference-api.nvidia.com; do not include /v1)",
    )
    p.add_argument(
        "--claude-model",
        default="",
        help="Model id passed to claude --model (overrides CLAUDE_MODEL)",
    )
    p.add_argument(
        "--claude-bin",
        default="",
        help="Claude CLI binary (overrides CLAUDE_BIN; default: claude)",
    )
    return p.parse_args()


# ---------------------------------------------------------------------------
# Per-job failure processing
# ---------------------------------------------------------------------------


def _get_failed_steps(job: dict) -> list[dict]:
    return [s for s in job.get("steps", []) if s.get("conclusion", "") not in ("success", "skipped")]


def _process_failed_job(
    job: dict,
    idx: int,
    log_out: str | None,
    run_url: str,
    wf_name: str,
    config: Config,
    tracker: TokenTracker,
    group_jobs: list[dict],
    source_refs: dict[str, str] | None = None,
) -> tuple[str, str, str]:
    """Analyse a single failed job.

    Returns ``(full_detail, slack_reply, summary_title)``.
    """
    job_name = job.get("name", "unknown")
    failed_steps = _get_failed_steps(job)

    job_log_content = ""
    if log_out:
        job_log_content = extract_relevant_failures(filter_log_for_job(log_out, job_name))

    related_items = ""
    if config.analyze_cause and job_log_content.strip():
        repos = classify_repos(job_name)
        repo = repos[0] if repos else ""
        try:
            since_date = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d")
        except Exception:
            since_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        related_items = find_related_github_items(
            repo,
            job_log_content,
            since_date,
            config,
            prefix="\u2022 ",
        )

    stacktraces: list[tuple[str, str, str]] = []
    title = f"Failure in {job_name}"

    if not job_log_content.strip():
        stacktraces.append(("(no logs available)", "Unable to fetch logs for this job", "Check the run link above"))
    else:
        blocks = split_into_blocks(job_log_content)
        block_groups = group_similar_blocks(blocks)
        rep_indices = [grp[0] for grp in block_groups]

        ai_results: dict[int, tuple[str, str, str, str]] = {}
        if config.analyze_cause and rep_indices:
            with ThreadPoolExecutor(max_workers=config.max_ai_workers) as ai_pool:
                futs = {
                    ai_pool.submit(
                        analyze_block,
                        blocks[bidx],
                        job_name,
                        wf_name,
                        related_items,
                        config,
                        tracker,
                    ): bidx
                    for bidx in rep_indices
                }
                for fut in as_completed(futs):
                    bidx = futs[fut]
                    try:
                        ai_results[bidx] = fut.result()
                    except Exception:
                        ai_results[bidx] = ("", "Unable to determine cause", "Pending investigation", "")

        for grp in block_groups:
            rep_bidx = grp[0]
            block = blocks[rep_bidx]
            ai_st, cause, fix, block_title = ai_results.get(rep_bidx, ("", "", "", ""))
            if rep_bidx == rep_indices[0] and block_title:
                title = block_title
            display_st = ai_st if ai_st else "\n".join([ln for ln in block.splitlines() if ln.strip()][:5])
            stacktraces.append((display_st, cause, fix))

            if len(grp) > 1:
                tracker.record_dedup_skip(len(grp) - 1)

    detail = format_failure_detail(
        idx=idx,
        job=job,
        failed_steps=failed_steps,
        stacktraces=stacktraces,
        related_items=related_items,
        run_url=run_url,
        analyze_cause=config.analyze_cause,
        analyze_fix=config.analyze_fix,
    )
    reply = format_failure_reply(
        idx,
        title,
        group_jobs,
        stacktraces,
        related_items,
        run_url,
        config.analyze_cause,
        config.analyze_fix,
        source_refs,
    )
    return detail, reply, title


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> None:
    args = parse_args()

    if not shutil.which("gh"):
        print("ERROR: missing required command: gh", file=sys.stderr)
        sys.exit(2)

    config = load_from_args(args)

    if config.analyze_cause and not shutil.which(config.claude_bin):
        print(
            f"ERROR: missing required command: {config.claude_bin} (needed for AI analysis; use --no-cause to skip)",
            file=sys.stderr,
        )
        sys.exit(2)
    if not config.repo:
        config.repo = detect_repo(config)
    if not config.repo:
        print("ERROR: could not determine repo. Set --repo or REPO env var.", file=sys.stderr)
        sys.exit(2)

    tracker = TokenTracker()
    out = OutputBuffer()

    # ---- Fetch run metadata ------------------------------------------------
    run = fetch_run(config.run_id, config)
    if not run:
        print(f"ERROR: could not fetch run {config.run_id}", file=sys.stderr)
        sys.exit(1)

    run_url = run.get("url", "")
    wf_name = run.get("workflowName", "")
    conclusion = run.get("conclusion", "")
    status = run.get("status", "")

    # ---- Fetch jobs --------------------------------------------------------
    jobs = fetch_jobs(config.run_id, config)
    if not jobs:
        print(f"ERROR: no jobs found for run {config.run_id}", file=sys.stderr)
        sys.exit(1)

    resolver_jobs = [j for j in jobs if j.get("name", "").endswith(" / resolve-commits")]
    if config.job_id:
        jobs = [j for j in jobs if j.get("databaseId") == config.job_id]
        if not jobs:
            print(f"ERROR: job {config.job_id} not found in run {config.run_id}", file=sys.stderr)
            sys.exit(1)

    # ---- Header ------------------------------------------------------------
    emoji = status_emoji(conclusion, status)
    out.print(f"*\U0001f50d Workflow Run Status — {wf_name}*")
    out.print()
    out.print(f"\u2022 *Run:* {run_url}")
    out.print(f"\u2022 *Status:* {status}")
    out.print(f"\u2022 *Conclusion:* {conclusion} {emoji}")
    out.print()

    # ---- Status table ------------------------------------------------------
    out.print("*Status Summary:*")
    out.print()
    out.print("```")
    table_lines = build_job_table(jobs)
    for line in table_lines:
        out.print(line)
    out.print("```")

    reply_details: list[str] = []
    group_titles: dict[int, str] = {}
    reply_results: dict[int, str] = {}
    failure_groups: list[list[dict]] = []

    # ---- Identify failed / in-progress / skipped jobs ----------------------
    failed_jobs = [
        j for j in jobs if j.get("status") == "completed" and j.get("conclusion", "") not in ("success", "skipped")
    ]
    inprog_jobs = [j for j in jobs if j.get("status") != "completed"]

    # ---- Failure details ---------------------------------------------------
    out.print()
    out.print("---")
    out.print()

    if not failed_jobs and not inprog_jobs:
        out.print("*\u2705 All jobs passed.*")
    elif not failed_jobs:
        out.print(f"*{EMOJI_HOURGLASS} No failures — {len(inprog_jobs)} job(s) still in progress.*")
        for j in inprog_jobs:
            out.print(f"  \u2022 `{j.get('name', 'unknown')}` — {j.get('status', 'unknown')}")
    else:
        out.print(f"*\U0001f534 Failure Details ({len(failed_jobs)} failed job(s)):*")

        # Fetch logs once for the whole run
        log_out: str | None = None
        if config.analyze_cause or config.print_logs:
            log_out = fetch_log(config.run_id, config, failed_only=True)

        # Keep variant-specific provenance: pinned, staging, and upstream may differ.
        resolver_logs = {}
        failed_variants = {j.get("name", "").split(" / ")[0] for j in failed_jobs}
        if log_out:
            for resolver in resolver_jobs:
                variant = resolver["name"].split(" / ")[0]
                if variant in failed_variants:
                    resolver_logs[variant] = fetch_job_log(config.run_id, resolver["databaseId"], config)

        # Group failed jobs by error similarity to deduplicate
        job_logs: list[str] = []
        for job in failed_jobs:
            jname = job.get("name", "unknown")
            jlog = ""
            if log_out:
                jlog = extract_relevant_failures(filter_log_for_job(log_out, jname))
            job_logs.append(jlog)

        job_token_sets = [compute_error_tokens(jl) for jl in job_logs]

        error_groups: list[list[int]] = []
        for i, tokens in enumerate(job_token_sets):
            placed = False
            for grp in error_groups:
                if error_similarity(tokens, job_token_sets[grp[0]]) >= ERROR_SIMILARITY_THRESHOLD:
                    grp.append(i)
                    placed = True
                    break
            if not placed:
                error_groups.append([i])

        # Process representative jobs concurrently
        failure_groups = [[failed_jobs[i] for i in group] for group in error_groups]
        display_idx = 0
        results_map: dict[int, str] = {}

        with ThreadPoolExecutor(max_workers=config.max_gh_workers) as pool:
            fut_map: dict = {}
            for member_indices in error_groups:
                rep_idx = member_indices[0]
                display_idx += 1
                fut = pool.submit(
                    _process_failed_job,
                    failed_jobs[rep_idx],
                    display_idx,
                    log_out,
                    run_url,
                    wf_name,
                    config,
                    tracker,
                    [failed_jobs[i] for i in member_indices],
                    source_links(
                        resolver_logs.get(failed_jobs[rep_idx].get("name", "").split(" / ")[0], ""),
                        filter_log_for_job(log_out, failed_jobs[rep_idx].get("name", "")) if log_out else "",
                    ),
                )
                fut_map[fut] = (display_idx, member_indices)

            for fut in as_completed(fut_map):
                didx, member_indices = fut_map[fut]
                try:
                    detail_text, reply_text, title = fut.result()
                except Exception as exc:
                    detail_text = f"\n*{didx}. (error processing failure: {exc})*\n"
                    title = "Failure analysis unavailable"
                    reply_text = format_failure_reply(
                        didx, title, [failed_jobs[i] for i in member_indices], [], "", run_url, False, False
                    )
                group_titles[didx] = title
                reply_results[didx] = reply_text

                dup_indices = member_indices[1:]
                if dup_indices:
                    tracker.record_dedup_skip(len(dup_indices))
                    dup_buf = OutputBuffer()
                    dup_buf.print()
                    dup_buf.print("_Same error also appears in:_")
                    for di in dup_indices:
                        dup_job = failed_jobs[di]
                        dup_name = dup_job.get("name", "unknown")
                        dup_job_id = dup_job.get("databaseId", "")
                        if dup_job_id and run_url:
                            dup_url = f"{run_url}/job/{dup_job_id}"
                            dup_buf.print(f"\u2022 `{dup_name}` \u2192 {dup_url}")
                        else:
                            dup_buf.print(f"\u2022 `{dup_name}`")
                    detail_text += dup_buf.text()

                results_map[didx] = detail_text

        first = True
        for didx in sorted(results_map):
            reply_details.append(reply_results[didx])
            if not first:
                out.print()
                out.print("---")
            first = False
            out.print(results_map[didx], end="")

        # In-progress jobs (if any alongside failures)
        if inprog_jobs:
            out.print()
            out.print("---")
            out.print()
            out.print(f"*{EMOJI_HOURGLASS} In-Progress Jobs ({len(inprog_jobs)}):*")
            for j in inprog_jobs:
                out.print(f"  \u2022 `{j.get('name', 'unknown')}` — {j.get('status', 'unknown')}")

    # ---- Output ------------------------------------------------------------
    out.flush_to_stdout()

    if config.output:
        out.flush_to_file(config.output)

    report = build_report(
        build_run_summary(
            run, jobs, failure_groups, [group_titles[i] for i in sorted(group_titles)], config.analyze_cause
        ),
        reply_details,
    )
    if config.slack_report:
        with open(config.slack_report, "w", encoding="utf-8") as report_file:
            json.dump(report, report_file, indent=2, ensure_ascii=False)

    if config.slack:
        if not send_report(report, config.slack_bot_token, config.slack_channel_id, config.slack_webhook_url):
            sys.exit(1)

    token_summary = tracker.summary(config)
    if token_summary:
        print(f"\n{token_summary}", file=sys.stderr)


if __name__ == "__main__":
    main()
