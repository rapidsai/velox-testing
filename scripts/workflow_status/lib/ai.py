#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""AI analysis via Claude, prompt template loading, and token tracking."""

from __future__ import annotations

import os
import random
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

from .config import Config
from .logs import strip_code_fences

_PROMPT_DIR = Path(__file__).resolve().parent.parent / "prompts"

_CLAUDE_ATTEMPTS = 3
_CLAUDE_RETRY_SLEEP = 3


def _load_prompt_template() -> str:
    path = _PROMPT_DIR / "analyze_failure.txt"
    return path.read_text(encoding="utf-8")


class TokenTracker:
    """Thread-safe accumulator for AI token consumption."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.api_calls = 0
        self.input_tokens = 0
        self.output_tokens = 0
        self.skipped_by_dedup = 0

    def record(self, input_toks: int, output_toks: int) -> None:
        with self._lock:
            self.api_calls += 1
            self.input_tokens += input_toks
            self.output_tokens += output_toks

    def record_dedup_skip(self, count: int = 1) -> None:
        with self._lock:
            self.skipped_by_dedup += count

    @staticmethod
    def _estimate_tokens(text: str) -> int:
        return max(1, len(text) // 4)

    def record_estimate(self, prompt: str, response: str) -> None:
        self.record(self._estimate_tokens(prompt), self._estimate_tokens(response))

    def summary(self, config: Config) -> str:
        if self.api_calls == 0 and self.skipped_by_dedup == 0:
            return ""
        lines = [
            "AI Token Usage:",
            f"  Model:            {config.claude_model}",
            f"  API calls:        {self.api_calls}",
            f"  Skipped (dedup):  {self.skipped_by_dedup}",
            f"  Input tokens:     ~{self.input_tokens:,}",
            f"  Output tokens:    ~{self.output_tokens:,}",
        ]
        return "\n".join(lines)


# ---- Internal dispatchers --------------------------------------------------


def _claude_subprocess_env(config: Config) -> dict[str, str]:
    """Env for Claude Code, including NVIDIA Inference Hub gateway settings.

    Inference Hub is an Anthropic-compatible LLM gateway. Claude Code sends
    ``Authorization: Bearer`` from ``ANTHROPIC_AUTH_TOKEN`` and posts to
    ``{ANTHROPIC_BASE_URL}/v1/messages``.
    """
    env = os.environ.copy()
    env["ANTHROPIC_BASE_URL"] = config.anthropic_base_url
    if config.anthropic_auth_token:
        env["ANTHROPIC_AUTH_TOKEN"] = config.anthropic_auth_token
    return env


def _truncate_log(content: str, max_chars: int = 30000) -> str:
    if len(content) <= max_chars:
        return content
    return f"[...truncated...]\n{content[-max_chars:]}"


def _analyze_with_claude(
    log_content: str,
    job_name: str,
    workflow_name: str,
    prefetched_items: str,
    config: Config,
    tracker: TokenTracker,
) -> str:
    if not shutil.which(config.claude_bin):
        return (
            "STACKTRACE:Unable to extract - claude CLI not found\nEND_STACKTRACE\n"
            "CAUSE:Unable to analyze - claude CLI not installed or not in PATH\n"
            "FIX:Install Claude Code CLI or set CLAUDE_BIN to the correct path"
        )

    truncated = _truncate_log(log_content)
    template = _load_prompt_template()

    related_section = ""
    if prefetched_items:
        related_section = (
            "\n\nRELATED GITHUB ISSUES AND PRs (found by searching error "
            "identifiers in velox/presto repos):\n"
            f"{prefetched_items}\n\n"
            "When suggesting a FIX, reference any relevant issue or PR from "
            "above that may have introduced or fixed the issue. Include the "
            "number and URL."
        )

    prompt = template.format(
        job_name=job_name,
        workflow_name=workflow_name,
        log_content=truncated,
        related_items_section=related_section,
        fix_extra=(
            ". If any of the RELATED GITHUB ISSUES AND PRs above are "
            "relevant to the failure, mention them with their number and URL"
            if prefetched_items
            else ""
        ),
        fix_format_extra=(", include relevant PR links if applicable" if prefetched_items else ""),
    )

    cmd = [
        config.claude_bin,
        "--print",
        "--model",
        config.claude_model,
        "--no-session-persistence",
        "--max-turns",
        "1",
        "--allowedTools",
        "",
    ]
    # Skip claude.ai OAuth when talking to Inference Hub / a custom gateway.
    if config.anthropic_base_url:
        cmd.insert(2, "--bare")

    # Without --bare the CLI needs claude.ai OAuth, so it is only a fallback for
    # a build that does not know the flag.
    variants = [cmd]
    if "--bare" in cmd:
        variants.append([c for c in cmd if c != "--bare"])

    env = _claude_subprocess_env(config)
    detail = "no attempt made"

    for attempt in range(1, _CLAUDE_ATTEMPTS + 1):
        for variant in variants:
            try:
                proc = subprocess.run(
                    variant,
                    input=prompt,
                    capture_output=True,
                    text=True,
                    timeout=180,
                    env=env,
                )
            except Exception as exc:
                detail = f"{type(exc).__name__}: {exc}"
            else:
                content = proc.stdout.strip()
                if content and proc.returncode == 0:
                    tracker.record_estimate(prompt, content)
                    return content
                # Claude Code reports in-run failures such as bad credentials on
                # stdout, so keep both streams for the diagnostic.
                err = (proc.stderr or "").strip()
                detail = err or content or f"empty output, exit {proc.returncode}"
            print(
                f"WARN: claude attempt {attempt}/{_CLAUDE_ATTEMPTS} failed: {detail[:1000]}",
                file=sys.stderr,
            )
        if attempt < _CLAUDE_ATTEMPTS:
            # Jitter so parallel workers retry at different times.
            time.sleep(_CLAUDE_RETRY_SLEEP * attempt + random.uniform(0, 1))

    return (
        "STACKTRACE:Unable to extract - Claude CLI returned no output\nEND_STACKTRACE\n"
        f"CAUSE:Unable to analyze - Claude CLI failed after {_CLAUDE_ATTEMPTS} attempts: {detail[:300]}\n"
        "FIX:"
    )


# ---- Public API -----------------------------------------------------------


def analyze_block(
    block: str,
    job_name: str,
    wf_name: str,
    related_items: str,
    config: Config,
    tracker: TokenTracker,
) -> tuple[str, str, str, str]:
    """Return ``(stacktrace, cause, fix, title)`` for one failure block."""
    resp = _analyze_with_claude(block, job_name, wf_name, related_items, config, tracker)

    stacktrace = ""
    cause = ""
    fix = ""
    title = ""

    st_match = re.search(
        r"STACKTRACE:\s*(.*?)\s*END_STACKTRACE",
        resp,
        re.DOTALL | re.IGNORECASE,
    )
    if st_match:
        cleaned = strip_code_fences(st_match.group(1).strip())
        st_lines = [ln for ln in cleaned.splitlines() if ln.strip()]
        stacktrace = "\n".join(st_lines[:5])

    for line in resp.splitlines():
        if line.upper().startswith("TITLE:"):
            title = re.sub(r"^TITLE:\s*", "", line, flags=re.IGNORECASE).strip()[:120]
        elif line.upper().startswith("CAUSE:"):
            cause = re.sub(r"^CAUSE:\s*", "", line, flags=re.IGNORECASE)
        elif line.upper().startswith("FIX:"):
            fix = re.sub(r"^FIX:\s*", "", line, flags=re.IGNORECASE)

    return stacktrace, cause, fix, title
