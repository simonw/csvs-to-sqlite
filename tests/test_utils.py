from csvs_to_sqlite import utils
import pytest
import sqlite3
import pandas as pd

TEST_TABLES = """
CREATE TABLE foo (
  id integer primary key,
  value text
);
"""


@pytest.mark.parametrize("table,expected", [("foo", True), ("bar", False)])
def test_table_exists(table, expected):
    conn = sqlite3.connect(":memory:")
    conn.executescript(TEST_TABLES)
    assert expected == utils.table_exists(conn, table)


def test_get_create_table_sql():
    df = pd.DataFrame([{"number": 1, "letter": "a"}])
    sql, columns = utils.get_create_table_sql("hello", df)
    assert (
        'CREATE TABLE "hello" (\n'
        '"index" INTEGER,\n'
        '  "number" INTEGER,\n'
        '  "letter" TEXT\n'
        ")"
    ) == sql
    assert {"index", "letter", "number"} == set(columns)


def test_refactor_dataframes():
    df = pd.DataFrame(
        [
            {"name": "Terry", "score": 0.5},
            {"name": "Terry", "score": 0.8},
            {"name": "Owen", "score": 0.7},
        ]
    )
    conn = sqlite3.connect(":memory:")
    output = utils.refactor_dataframes(
        conn, [df], {"name": ("People", "first_name")}, False
    )
    assert 1 == len(output)
    dataframe = output[0]
    # There should be a 'People' table in sqlite
    assert [(1, "Terry"), (2, "Owen")] == conn.execute(
        "select id, first_name from People"
    ).fetchall()
    assert (
        "   name  score\n" "0     1    0.5\n" "1     1    0.8\n" "2     2    0.7"
    ) == str(dataframe)


def test_extract_keeps_distinct_float_labels_across_files():
    conn = sqlite3.connect(":memory:")
    first = pd.DataFrame({"code": [1000001.0, 1000002.0, None, 1.2345671, 1.2345672]})
    second = pd.DataFrame({"code": ["1000002", "1.2345671"]})
    foreign_keys = {"code": ("codes", "label")}
    utils.refactor_dataframes(conn, [first], foreign_keys, False)
    utils.refactor_dataframes(conn, [second], foreign_keys, False)

    assert conn.execute("select label from codes order by id").fetchall() == [
        ("1000001",),
        ("1000002",),
        ("1.2345671",),
        ("1.2345672",),
    ]
    assert first.code.dropna().tolist() == [1, 2, 3, 4]
    assert pd.isnull(first.code.iloc[2])
    assert second.code.tolist() == [2, 3]
