# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import re
from collections.abc import Iterable

# Built-in result filenames and CTAS tables use lower-case IDs; iteration
# tables (e.g. q23a_iteration_2) are not canonical results.
RESULT_QUERY_ID = re.compile(r"q([0-9]+)([ab]?)")
_QUERY_SELECTOR = re.compile(r"Q?([0-9]+)([AB]?)")


def result_id_sort_key(query_id: str) -> tuple[int, str]:
    match = RESULT_QUERY_ID.fullmatch(query_id)
    if match is None:
        raise ValueError(f"Invalid result query ID: {query_id!r}")
    number, suffix = match.groups()
    return int(number), suffix


def select_query_ids(available_ids: Iterable[str], selection: str | None) -> list[str]:
    """Select built-in statements by number or ID, in the requested order."""
    available = dict.fromkeys(available_ids)
    if not selection or not selection.strip():
        return list(available)

    selected = []
    for token in selection.split(","):
        match = _QUERY_SELECTOR.fullmatch(token.strip().upper())
        if match:
            number, suffix = match.groups()
            query_id = f"Q{int(number)}{suffix}"
            if query_id in available:
                selected.append(query_id)
                continue
        raise ValueError(f"Invalid Query ID: {token.strip()!r}. Select an ID from the benchmark catalog.")
    return selected
