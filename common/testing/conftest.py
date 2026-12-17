# SPDX-FileCopyrightText: Copyright (c) 2025-2026, NVIDIA CORPORATION.
# SPDX-License-Identifier: Apache-2.0

import json
import re
from collections import Counter

from common.testing.query_ids import select_query_ids
from common.testing.test_utils import get_queries


def pytest_generate_tests(metafunc):
    for benchmark_type in ("tpch", "tpcds"):
        fixture_name = f"{benchmark_type}_query_id"
        if fixture_name in metafunc.fixturenames:
            selection = metafunc.config.getoption("--queries")
            metafunc.parametrize(fixture_name, select_query_ids(get_queries(benchmark_type), selection))

    CUSTOM_FIXTURE_NAME = "custom_query_id"
    if CUSTOM_FIXTURE_NAME in metafunc.fixturenames:
        queries_file = metafunc.config.getoption("--queries-file")
        queries = metafunc.config.getoption("--queries")
        metafunc.parametrize(CUSTOM_FIXTURE_NAME, _get_custom_query_ids(queries_file, queries))


def _reject_duplicate_keys(pairs):
    counts = Counter(key for key, _ in pairs)
    duplicates = [key for key, count in counts.items() if count > 1]
    if duplicates:
        raise ValueError(f"Duplicate query IDs: {', '.join(duplicates)}")
    return dict(pairs)


def _get_custom_query_ids(queries_file, selected_query_ids):
    """Query IDs of the custom benchmark type: the keys of the queries file, in file order."""
    if not queries_file:
        raise ValueError("--queries-file is required for the custom benchmark type.")
    with open(queries_file) as file:
        queries = json.load(file, object_pairs_hook=_reject_duplicate_keys)
    if not isinstance(queries, dict) or not queries:
        raise ValueError(f"{queries_file} must contain a non-empty JSON object that maps query IDs to SQL text.")
    # A query ID is passed on the command line and is part of a SQL comment and of file names. Each query result
    # is written to query_results/<lower-case query ID>.parquet.
    lower_case_id_counts = Counter(query_id.lower() for query_id in queries)
    unusable = [
        query_id
        for query_id in queries
        if not re.fullmatch(r"[A-Za-z0-9_-]+", query_id) or lower_case_id_counts[query_id.lower()] > 1
    ]
    if unusable:
        raise ValueError(
            f"Query IDs in {queries_file} must be unique ignoring case and may contain only letters, digits, "
            f"'_' and '-': {', '.join(unusable)}"
        )
    if selected_query_ids and selected_query_ids.strip():
        selected = [query_id.strip() for query_id in selected_query_ids.split(",")]
        unknown = [query_id for query_id in selected if query_id not in queries]
        if unknown:
            raise ValueError(f"Query IDs not found in {queries_file}: {', '.join(unknown)}")
        return selected
    return list(queries)
