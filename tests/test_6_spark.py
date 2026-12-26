"""Does the PySpark version give the same answer as the SQL? Both run here on the same files.

To run the other tests on Spark as well: python -m pytest --engine spark
"""

from pathlib import Path

import pytest

from pipeline.run import connect, run_day
from tests.conftest import DAY1, DAY2, Shop, customer, order

SOURCE = Path(__file__).resolve().parent.parent / "data" / "source"
TABLES = ["clean_customers", "clean_products", "checked_orders", "rejected_orders", "clean_orders", "superseded_orders",
          "dim_customer", "dim_product", "fact_orders", "daily_sales"]


def contents(con, table):
    """Column names, column types and every row."""
    return (con.execute(f"DESCRIBE work.{table}").fetchall(), con.execute(f"SELECT * FROM work.{table} ORDER BY ALL").fetchall())


@pytest.fixture(scope="module")
def both(spark_session):
    """The sample files, loaded by each engine."""
    engines = {"sql": connect(), "spark": connect()}
    results = {}
    for name, con in engines.items():
        session = spark_session if name == "spark" else None
        results[name] = [run_day(con, folder, spark=session) for folder in sorted(SOURCE.iterdir())]
    yield engines, results
    for con in engines.values():
        con.close()


@pytest.mark.parametrize("table", TABLES)
def test_both_engines_build_the_same_table(both, table):
    engines, _ = both
    assert contents(engines["spark"], table) == contents(engines["sql"], table)


def test_both_engines_pass_the_same_checks(both):
    _, results = both
    assert results["spark"] == results["sql"]
    assert all(r.published for r in results["spark"])


# Text that databases like to read in their own way.
ODD = {
    "order_date": ["2026", "2026-01", "2026-1-5", " 2026-01-05 ", "05/01/2026", "20260105", "today", "2026-01-05 10:00:00", "2026-02-30", "0", "2026-01-05 late"],
    "quantity": ["1.5", "1e1", " 3 ", "+3", "007", "3 pairs", "99999999999", "0x10", "1,000"],
    "unit_price": [" 9.99 ", "9.995", "9.994", "1e1", "-0.00", "$5", "1,50", "NaN", "inf", "123456789.00", "+5", ".5", "5."],
    "discount_pct": ["7.5", "10%", " 10 ", "-5", "1e1", "+5"],
    "status": ["SHIPPED", " placed", "shipped,", "null"],
    "updated_at": ["yesterday", "now", "2026", "2026-01-05", "2026-01-05T10:00:00", "2026-01-05 25:00:00", "10:00", "2026-01-05 10:00"],
}


def test_both_engines_read_odd_values_the_same_way(tmp_path, spark_session):
    orders = [order(f"{column}={text}", **{column: text}) for column, texts in ODD.items() for text in texts]
    tables = []
    for name, session in (("sql", None), ("spark", spark_session)):
        shop = Shop(tmp_path / name, session)
        shop.run(DAY1, orders)
        tables.append(dict((row[0], row[1:]) for row in shop.query(
            "SELECT order_id, reject_reason, order_date, quantity, unit_price, discount_pct, status, updated_at FROM work.checked_orders")))
        shop.con.close()
    sql, spark = tables
    assert len(sql) == len(orders)
    assert {k: (sql[k], spark[k]) for k in sql if sql[k] != spark[k]} == {}


def any_copy(df, key, *newest_first):
    return df.dropDuplicates(list(key))


def no_dates(orders, history):
    return orders.join(history.select("customer_id", "country"), "customer_id", "left")


def only_current(orders, history):
    return no_dates(orders, history.filter("is_current"))


BUGS = {
    "dropDuplicates keeps any copy, not the newest": ("latest", any_copy, "Order amounts match a recount from the raw files"),
    "the join ignores customer history": ("add_country", no_dates, "Each order appears once"),
    "the join uses today's country for old orders": ("add_country", only_current, "Orders use the customer's country on the order date"),
}


@pytest.mark.parametrize("bug", BUGS)
def test_a_bug_planted_in_spark_is_blocked(tmp_path, spark_session, monkeypatch, bug):
    step, broken, expected_check = BUGS[bug]
    shop = Shop(tmp_path, spark_session)
    assert shop.run(DAY1, [order("O1", quantity="1")], [customer()]).published
    before = shop.query("SELECT * FROM mart.fact_orders")

    monkeypatch.setattr(f"pipeline.spark.{step}", broken)
    result = shop.run(DAY2, [order("O1", quantity="2", updated_at=f"{DAY2} 09:00:00"), order("O2", order_date=DAY2)],
                      [customer(city="Dubai", country="AE")])

    assert not result.published
    assert expected_check in [r.check.name for r in result.checks if r.blocks]
    assert shop.query("SELECT * FROM mart.fact_orders") == before
    shop.con.close()
