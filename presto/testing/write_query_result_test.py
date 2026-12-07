# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from decimal import Decimal

import pandas as pd

from common.testing.result_comparison import validate_query_result
from presto.testing.performance_benchmarks.common_fixtures import write_query_result


class FakeCursor:
    # The Presto client returns DECIMAL values as strings.
    description = (("revenue", "decimal(14,2)"), ("id", "varchar"))

    def fetchall(self):
        return [["1135171.38", "9"], ["971187.80", "10"], [None, "11"]]


def test_written_decimal_results_validate_numerically(tmp_path):
    write_query_result(FakeCursor(), tmp_path, "Q1")

    actual = pd.read_parquet(tmp_path / "query_results" / "q1.parquet")
    expected = pd.DataFrame({"revenue": [Decimal("1135171.38"), Decimal("971187.80"), None], "id": ["9", "10", "11"]})
    query = "SELECT revenue, id FROM t ORDER BY revenue DESC"
    assert validate_query_result("q1", actual, expected, query) == ("passed", None)
