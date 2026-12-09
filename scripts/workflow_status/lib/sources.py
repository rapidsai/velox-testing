# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Build source links from the run's resolved commits and observed log paths."""

from __future__ import annotations

import re

from .logs import strip_log_prefixes

_LOCATION = re.compile(
    r"/workspace/(?P<project>velox|presto)/(?P<path>[\w./-]+\.(?:cpp|h|cu|cuh|java|py|sh)):(?P<line>\d+)"
)


def source_links(resolve_log: str, job_log: str) -> dict[str, str]:
    """Only link observed file/line references with an unambiguous repo and SHA."""
    resolved = strip_log_prefixes(resolve_log)
    commits = {}
    for project in ("velox", "presto"):
        repos = set(re.findall(rf"\b{project.upper()}_REPO:\s*([\w.-]+/[\w.-]+)", resolved))
        shas = set(re.findall(rf"\b{project.capitalize()} SHA:\s*([0-9a-f]{{40}})\b", resolved))
        if len(repos) == len(shas) == 1:
            commits[project] = (repos.pop(), shas.pop())
    candidates: dict[str, set[str]] = {}
    for match in _LOCATION.finditer(job_log):
        if match["project"] not in commits or ".." in match["path"].split("/"):
            continue
        repo, sha = commits[match["project"]]
        path, line = match["path"], match["line"]
        url = f"https://github.com/{repo}/blob/{sha}/{path}#L{line}"
        for key in (match[0], f"{path}:{line}", f"{path.rsplit('/', 1)[-1]}:{line}"):
            candidates.setdefault(key, set()).add(url)
    return {key: next(iter(urls)) for key, urls in candidates.items() if len(urls) == 1}


def link_analysis(text: str, links: dict[str, str]) -> str:
    """Escape prose and insert only source links derived from run metadata."""

    def escape(value: str) -> str:
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    if not links:
        return escape(text)
    # Include optional inline-code delimiters so they do not disable link rendering.
    pattern = re.compile(
        r"`?(?<![\w/])(" + "|".join(re.escape(key) for key in sorted(links, key=len, reverse=True)) + r")(?![\w:])`?"
    )
    pieces = []
    end = 0
    for match in pattern.finditer(text):
        pieces.extend((escape(text[end : match.start()]), f"<{links[match[1]]}|{escape(match[1])}>"))
        end = match.end()
    pieces.append(escape(text[end:]))
    return "".join(pieces)
