"""The same cleaning and tables as pipeline/sql, written in PySpark.

DuckDB hands over the raw tables, Spark builds the work tables, and the same quality gate judges them.
Every function takes DataFrames and returns DataFrames, so each step can be tested or replaced alone.
"""

import tempfile
from decimal import Decimal
from functools import reduce
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from pipeline.contract import COLUMNS

# Spark's own casts accept "yesterday" as a date and "2026" as 1 January, so the shape is checked first.
DATE = r"^\s*\d{4}-\d{1,2}-\d{1,2}([ T]\d{1,2}:\d{2}.*)?\s*$"  # the time is optional
WHOLE = r"^-?[0-9]+$"


def start():
    """A local Spark with two workers, which is plenty for the sample files."""
    spark = (
        SparkSession.builder.master("local[2]").appName("shop-pipeline")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", False)
        .config("spark.ui.showConsoleProgress", False)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def latest(df, key, *newest_first):
    """Keep one row per key: the newest."""
    w = Window.partitionBy(*key).orderBy(*[F.col(c).desc() for c in newest_first])
    return df.withColumn("_n", F.row_number().over(w)).filter("_n = 1").drop("_n")


def cast_if(column, shape, kind):
    """Cast only text of the right shape. Anything else becomes null, and is rejected later with a reason."""
    return F.when(column.rlike(shape), column.try_cast(kind))


def clean_customers(raw):
    tidy = raw.select(
        "load_date", "row_no",
        F.trim("customer_id").alias("customer_id"),
        F.trim("name").alias("name"),
        F.lower(F.trim("email")).alias("email"),
        F.trim("city").alias("city"),
        F.upper(F.trim("country")).alias("country"),
    ).filter("customer_id <> ''")
    return latest(tidy, ["load_date", "customer_id"], "row_no").drop("row_no")


def clean_products(raw):
    tidy = raw.select(
        "load_date", "row_no", *[F.trim(c).alias(c) for c in COLUMNS["products"]]
    ).filter("product_id <> ''")
    return latest(tidy, ["product_id"], "load_date", "row_no").drop("load_date", "row_no")


def check_orders(raw, customers, products):
    """Type every order and give each broken one the first reason that applies."""
    discount = F.trim("discount_pct")
    typed = raw.select(
        "load_date", "row_no",
        F.nullif(F.trim("order_id"), F.lit("")).alias("order_id"),
        F.trim("customer_id").alias("customer_id"),
        F.trim("product_id").alias("product_id"),
        cast_if(F.col("order_date"), DATE, "date").alias("order_date"),
        cast_if(F.trim("quantity"), WHOLE, "int").alias("quantity"),
        F.col("unit_price").try_cast("decimal(10,2)").alias("unit_price"),
        # Blank means no discount.
        F.when(F.coalesce(discount, F.lit("")) == "", 0).otherwise(cast_if(discount, WHOLE, "int")).alias("discount_pct"),
        F.lower(F.trim("status")).alias("status"),
        cast_if(F.col("updated_at"), DATE, "timestamp_ntz").alias("updated_at"),
    )
    known_customers = customers.select("customer_id").distinct().withColumn("known_customer", F.lit(True))
    known_products = products.select("product_id").withColumn("known_product", F.lit(True))
    c = F.col
    reasons = [
        (c("order_id").isNull(), "no order id"),
        (c("order_date").isNull(), "bad date"),
        (c("order_date") > c("load_date"), "date in the future"),
        (c("quantity").isNull() | (c("quantity") <= 0), "bad quantity"),
        (c("unit_price").isNull() | (c("unit_price") < 0), "bad price"),
        (c("discount_pct").isNull() | ~c("discount_pct").between(0, 100), "bad discount"),
        (c("status").isNull() | ~c("status").isin("placed", "shipped", "cancelled"), "unknown status"),
        (c("updated_at").isNull(), "bad update time"),
        (c("known_customer").isNull(), "unknown customer"),
        (c("known_product").isNull(), "unknown product"),
    ]
    return (
        typed.join(known_customers, "customer_id", "left").join(known_products, "product_id", "left")
        .withColumn("reject_reason", F.coalesce(*[F.when(broken, F.lit(why)) for broken, why in reasons]))
        .select(*typed.columns, "reject_reason")
    )


def customer_history(customers):
    """Slowly changing dimension, type 2: one row per version of a customer."""
    details = ["name", "email", "city", "country"]
    w = Window.partitionBy("customer_id").orderBy("load_date")
    changed = reduce(lambda a, b: a | b, [~F.col(c).eqNullSafe(F.lag(c).over(w)) for c in details])
    versions = customers.withColumn("_new", F.lag("load_date").over(w).isNull() | changed).filter("_new")
    following = F.lead("load_date").over(w)
    return versions.select(
        "customer_id", *details,
        # The first version also covers orders placed before we first saw the customer.
        F.when(F.row_number().over(w) == 1, F.lit("1900-01-01").cast("date")).otherwise(F.col("load_date")).alias("valid_from"),
        F.coalesce(following, F.lit("9999-12-31").cast("date")).alias("valid_to"),
        following.isNull().alias("is_current"),
    )


def add_country(orders, history):
    """Join each order to the customer as they were on the order date."""
    versions = history.select("customer_id", "country", "valid_from", "valid_to")
    return orders.join(versions, "customer_id", "left").filter(
        "valid_from IS NULL OR (order_date >= valid_from AND order_date < valid_to)")


def order_facts(orders, history):
    # Decimal, not 0.01: a plain Python number would turn money into floating point.
    amount = F.round(F.col("quantity") * F.col("unit_price") * (100 - F.col("discount_pct")) * F.lit(Decimal("0.01")), 2)
    return add_country(orders, history).select(
        "order_id", "order_date", "customer_id", "country", "product_id", "quantity", "unit_price", "discount_pct",
        amount.cast("decimal(14,2)").alias("amount"), "status")


def daily_sales(facts):
    return facts.filter("status <> 'cancelled'").groupBy("order_date", "country").agg(
        F.count("*").alias("orders"), F.sum("amount").cast("decimal(18,2)").alias("revenue"))


def build(raw):
    """All the work tables, from the three raw ones."""
    customers, products = clean_customers(raw["customers"]), clean_products(raw["products"])
    checked = check_orders(raw["orders"], customers, products).cache()
    valid = checked.filter("reject_reason IS NULL").drop("reject_reason")
    orders = latest(valid, ["order_id"], "updated_at", "load_date", "row_no").cache()
    history = customer_history(customers)
    facts = order_facts(orders, history).cache()
    return {
        "clean_customers": customers,
        "clean_products": products,
        "checked_orders": checked,
        "rejected_orders": checked.filter("reject_reason IS NOT NULL"),
        "clean_orders": orders,
        "superseded_orders": valid.join(orders, ["load_date", "row_no"], "left_anti"),
        "dim_customer": history,
        "dim_product": products,
        "fact_orders": facts,
        "daily_sales": daily_sales(facts),
    }


def transform(con, spark):
    """Rebuild the work tables with Spark. Parquet files carry the data there and back."""
    with tempfile.TemporaryDirectory() as folder:
        raw = {}
        for table in COLUMNS:
            path = Path(folder) / f"raw_{table}.parquet"
            con.execute(f"COPY raw.{table} TO '{path}' (FORMAT parquet)")
            raw[table] = spark.read.parquet(str(path))
        try:
            for table, df in build(raw).items():
                path = Path(folder) / table
                df.write.parquet(str(path))
                con.execute(f"CREATE OR REPLACE TABLE work.{table} AS SELECT * FROM read_parquet('{path}/*.parquet')")
        finally:
            spark.catalog.clearCache()
