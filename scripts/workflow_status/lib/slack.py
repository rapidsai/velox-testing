#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Slack Block Kit payload builder, mrkdwn chunking, and webhook sender."""

from __future__ import annotations

import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

SLACK_BLOCK_TEXT_LIMIT = 3000
SLACK_MESSAGE_BLOCK_LIMIT = 50


def build_report(summary: str, details: list[str]) -> dict:
    """Build a parent message and bounded replies, preserving all detail blocks."""
    replies = []
    for detail in details:
        payload = build_payload(detail)
        blocks = payload["blocks"]
        for start in range(0, len(blocks), SLACK_MESSAGE_BLOCK_LIMIT):
            replies.append({"text": payload["text"], "blocks": blocks[start : start + SLACK_MESSAGE_BLOCK_LIMIT]})
    return {"parent": build_payload(summary), "replies": replies}


def _post_message(payload: dict, token: str) -> str:
    """Post via Web API, retrying explicit rate limits but not ambiguous failures."""
    req = urllib.request.Request(
        "https://slack.com/api/chat.postMessage",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json; charset=utf-8", "Authorization": f"Bearer {token}"},
        method="POST",
    )
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                result = json.load(resp)
            break
        except urllib.error.HTTPError as exc:
            if exc.code != 429 or attempt == 2:
                raise
            time.sleep(max(1, int(exc.headers.get("Retry-After", "1"))))
    if not result.get("ok") or not result.get("ts"):
        raise RuntimeError(f"Slack chat.postMessage failed: {result.get('error', 'missing timestamp')}")
    return result["ts"]


def send_report(report: dict, token: str = "", channel: str = "", webhook_url: str = "") -> bool:
    """Send details under one parent; webhook-only installations get the summary."""
    if not token:
        print("WARN: SLACK_BOT_TOKEN not set; sending summary only (details are in report artifacts)", file=sys.stderr)
        return send_webhook(report["parent"], webhook_url)
    if not channel:
        print("ERROR: SLACK_CHANNEL_ID is required with SLACK_BOT_TOKEN", file=sys.stderr)
        return False
    try:
        options = {"channel": channel, "unfurl_links": False, "unfurl_media": False}
        parent_ts = _post_message({**report["parent"], **options}, token)
        for reply in report["replies"]:
            time.sleep(1)  # Slack allows approximately one message per second per channel.
            _post_message({**reply, **options, "thread_ts": parent_ts}, token)
    except Exception as exc:
        print(f"ERROR: Slack report delivery failed: {exc}", file=sys.stderr)
        return False
    return True


def split_mrkdwn_sections(content: str) -> list[str]:
    """Split mrkdwn content on '---' lines into individual sections."""
    sections: list[str] = []
    current: list[str] = []
    for line in content.splitlines(keepends=True):
        if re.match(r"^\s*---\s*$", line):
            text = "".join(current).strip()
            if text:
                sections.append(text)
            current = []
        else:
            current.append(line)
    trailing = "".join(current).strip()
    if trailing:
        sections.append(trailing)
    return sections


def _has_content(fragment: str) -> bool:
    """True if *fragment* holds anything besides code-fence markers."""
    return any(ln.strip() and not ln.strip().startswith("```") for ln in fragment.splitlines())


def split_code_blocks(section: str) -> list[str]:
    """Split a section into alternating text and code-fenced fragments."""
    fragments: list[str] = []
    current: list[str] = []
    in_code = False
    for line in section.splitlines(keepends=True):
        stripped = line.strip()
        if stripped.startswith("```"):
            if in_code:
                current.append(line)
                fragments.append("".join(current).strip())
                current = []
                in_code = False
            else:
                text_before = "".join(current).strip()
                if text_before:
                    fragments.append(text_before)
                current = [line]
                in_code = True
        else:
            current.append(line)
    trailing = "".join(current).strip()
    if trailing:
        if in_code:
            trailing += "\n```"
        fragments.append(trailing)
    return [f for f in fragments if f and _has_content(f)]


def chunk_text(text: str, max_len: int = SLACK_BLOCK_TEXT_LIMIT) -> list[str]:
    """Split text into chunks that fit within Slack's block text limit.

    When a fenced code block is split, each piece is re-wrapped with fences.
    Those extra characters are reserved so no chunk exceeds *max_len* (Slack
    rejects section text over 3000 characters).
    """
    if len(text) <= max_len:
        return [text]
    is_code = text.lstrip().startswith("```")
    # Room left for "\n```" when closing a split code chunk.
    body_limit = max_len - 4 if is_code else max_len
    chunks: list[str] = []
    current: list[str] = []
    current_len = 0

    def flush(*, final: bool) -> None:
        nonlocal current, current_len
        chunk = "".join(current).rstrip()
        if not chunk.strip("`").strip():
            # Nothing but fences so far; keep buffering instead of emitting.
            if final:
                current, current_len = [], 0
            return
        if is_code and chunk.count("```") % 2:
            chunk += "\n```"
        chunks.append(chunk)
        current = []
        current_len = 0
        if is_code and not final:
            current.append("```\n")
            current_len = 4

    for line in text.splitlines(keepends=True):
        if current and current_len + len(line) > body_limit:
            flush(final=False)
        # A single line longer than the budget has to be broken mid-line.
        while len(line) > body_limit - current_len:
            room = body_limit - current_len
            current.append(line[:room])
            current_len += room
            line = line[room:]
            flush(final=False)
        current.append(line)
        current_len += len(line)
    flush(final=True)
    return chunks


def build_payload(mrkdwn_text: str) -> dict:
    """Convert mrkdwn text (with ``---`` separators) into a Slack Block Kit payload."""
    sections = split_mrkdwn_sections(mrkdwn_text)
    blocks: list[dict] = []
    for i, section in enumerate(sections):
        if i > 0:
            blocks.append({"type": "divider"})
        for fragment in split_code_blocks(section):
            for c in chunk_text(fragment):
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": c}})
    fallback = sections[0][:200] if sections else ""
    return {"text": fallback, "blocks": blocks}


def send_webhook(payload: dict, webhook_url: str) -> bool:
    """Post a Slack Block Kit payload to a webhook URL.

    Returns ``True`` on success, ``False`` on failure.
    """
    if not webhook_url:
        print("WARN: SLACK_WEBHOOK_URL not set, skipping Slack notification", file=sys.stderr)
        return False
    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            webhook_url,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            ok = 200 <= resp.status < 300
            if ok:
                print("Slack notification sent successfully", file=sys.stderr)
            else:
                print(f"WARN: Slack webhook returned status {resp.status}", file=sys.stderr)
            return ok
    except Exception as exc:
        print(f"WARN: Slack webhook failed: {exc}", file=sys.stderr)
        return False


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Send a saved workflow report to Slack")
    parser.add_argument("report", help="JSON file containing parent and replies")
    args = parser.parse_args()
    with open(args.report, encoding="utf-8") as report_file:
        report = json.load(report_file)
    sys.exit(
        0
        if send_report(
            report,
            token=os.environ.get("SLACK_BOT_TOKEN", ""),
            channel=os.environ.get("SLACK_CHANNEL_ID", ""),
            webhook_url=os.environ.get("SLACK_WEBHOOK_URL", ""),
        )
        else 1
    )
