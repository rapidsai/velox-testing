# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from decimal import Decimal

import duckdb
import pytest

from common.testing.query_ids import select_query_ids
from common.testing.test_utils import get_queries

COMPANIONS = {"Q14B", "Q23A", "Q24B", "Q39B"}


def test_tpcds_catalog_contains_all_103_statements():
    queries = get_queries("tpcds")
    assert set(queries) == {f"Q{number}" for number in range(1, 100)} | COMPANIONS
    assert select_query_ids(queries, None) == list(queries)
    assert all(len(duckdb.extract_statements(sql)) == 1 for sql in queries.values())


def test_tpcds_selection_preserves_numeric_ids_and_selects_companions():
    queries = get_queries("tpcds")
    assert select_query_ids(queries, "23, q14b,23A,Q24,24b,039B") == ["Q23", "Q14B", "Q23A", "Q24", "Q24B", "Q39B"]
    for invalid_id in ("23b", "100", "14,"):
        with pytest.raises(ValueError, match="Invalid Query ID"):
            select_query_ids(queries, invalid_id)


def test_q23_does_not_count_an_item_twice_when_it_is_frequent_on_two_dates():
    queries = get_queries("tpcds")
    with duckdb.connect() as db:
        db.execute("""
            CREATE TABLE date_dim(d_date_sk INTEGER, d_date DATE, d_year INTEGER, d_moy INTEGER);
            INSERT INTO date_dim VALUES
                (1, '2000-01-01', 2000, 1), (2, '2000-01-02', 2000, 1), (3, '2000-02-01', 2000, 2);
            CREATE TABLE item(i_item_sk INTEGER, i_item_desc VARCHAR);
            INSERT INTO item VALUES (1, 'frequent'), (2, 'infrequent');
            CREATE TABLE customer(c_customer_sk INTEGER, c_last_name VARCHAR, c_first_name VARCHAR);
            INSERT INTO customer VALUES (1, 'Buyer', 'Repeat'), (2, 'Buyer', 'Occasional');
            CREATE TABLE store_sales(
                ss_item_sk INTEGER, ss_sold_date_sk INTEGER, ss_customer_sk INTEGER,
                ss_quantity INTEGER, ss_sales_price DECIMAL(7, 2)
            );
            INSERT INTO store_sales SELECT 1, day, 1, 1, 10 FROM range(1, 3) d(day), range(5);
            INSERT INTO store_sales VALUES (2, 1, 2, 1, 1);
            CREATE TABLE catalog_sales(
                cs_item_sk INTEGER, cs_sold_date_sk INTEGER, cs_bill_customer_sk INTEGER,
                cs_quantity INTEGER, cs_list_price DECIMAL(7, 2)
            );
            INSERT INTO catalog_sales VALUES (1, 3, 1, 2, 6), (2, 3, 1, 1, 90), (1, 3, 2, 1, 90);
            CREATE TABLE web_sales(
                ws_item_sk INTEGER, ws_sold_date_sk INTEGER, ws_bill_customer_sk INTEGER,
                ws_quantity INTEGER, ws_list_price DECIMAL(7, 2)
            );
            INSERT INTO web_sales VALUES (1, 3, 1, 4, 5), (1, 1, 1, 1, 90), (1, 3, NULL, 1, 90);
            """)

        assert db.execute(queries["Q23"]).fetchall() == [
            ("Buyer", "Repeat", Decimal("12")),
            ("Buyer", "Repeat", Decimal("20")),
        ]
        assert db.execute(queries["Q23A"]).fetchall() == [(Decimal("32"),)]
