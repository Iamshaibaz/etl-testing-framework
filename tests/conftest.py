"""A tiny shop for each test: write only the rows the test is about, then run the real pipeline on them."""

import csv
import shutil

import pytest

from pipeline.contract import COLUMNS
from pipeline.run import SQL_DIR, connect, run_day

DAY1, DAY2, DAY3 = "2026-01-05", "2026-01-06", "2026-01-07"


def customer(customer_id="C1", **changes):
    return {"customer_id": customer_id, "name": "Asha Rao", "email": "asha@example.com",
            "city": "Hyderabad", "country": "IN", **changes}


def order(order_id="O1", **changes):
    return {"order_id": order_id, "customer_id": "C1", "product_id": "P1", "order_date": DAY1, "quantity": "2",
            "unit_price": "10.00", "discount_pct": "0", "status": "placed", "updated_at": f"{DAY1} 10:00:00", **changes}


PRODUCT = {"product_id": "P1", "name": "Trail shoes", "category": "Footwear"}


def pytest_addoption(parser):
    parser.addoption("--engine", choices=["sql", "spark"], default="sql", help="run the pipeline tests on SQL or on PySpark")


@pytest.fixture(scope="session")
def spark_session(request):
    if request.config.getoption("--engine") == "sql":  # asked for by name, a missing Spark is an error
        pytest.importorskip("pyspark", reason="PySpark is optional: pip install -r requirements-spark.txt")
    from pipeline.spark import start
    session = start()
    yield session
    session.stop()


@pytest.fixture(scope="session")
def spark(request):
    """The Spark session when the tests run with --engine spark, otherwise None."""
    return request.getfixturevalue("spark_session") if request.config.getoption("--engine") == "spark" else None


class Shop:
    def __init__(self, tmp_path, spark=None):
        self.spark = spark
        self.source = tmp_path / "source"
        self.sql = tmp_path / "sql"
        shutil.copytree(SQL_DIR, self.sql)
        self.con = connect()

    def write(self, day, table, rows, columns=None):
        folder = self.source / day
        folder.mkdir(parents=True, exist_ok=True)
        columns = columns or COLUMNS[table]
        with open(folder / f"{table}.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, columns, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)

    def run(self, day=DAY1, orders=None, customers=None):
        """Write the day's files (unless orders is None, which reuses them) and run the pipeline."""
        if orders is not None:
            self.write(day, "orders", orders)
            self.write(day, "customers", customers or [customer()])
            self.write(day, "products", [PRODUCT])
        return run_day(self.con, self.source / day, self.sql, self.spark)

    def query(self, sql):
        return self.con.execute(sql).fetchall()

    def plant_bug(self, file, old, new):
        if self.spark:
            pytest.skip("this bug goes into the SQL; the Spark ones are in test_6_spark.py")
        path = self.sql / file
        text = path.read_text(encoding="utf-8")
        assert text.count(old) == 1, f"expected one match for: {old}"
        path.write_text(text.replace(old, new), encoding="utf-8")


@pytest.fixture
def shop(tmp_path, spark):
    s = Shop(tmp_path, spark)
    yield s
    s.con.close()
