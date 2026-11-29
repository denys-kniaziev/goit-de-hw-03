"""Homework 03: six stages of purchase analysis with PySpark DataFrames."""

import csv
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

ROOT = Path(__file__).resolve().parent
OUTPUT = ROOT / "output"


def show_stage(filename, title, frames):
    """Print and save the DataFrame output for this stage."""
    buffer = StringIO()
    with redirect_stdout(buffer):
        print(title)
        for label, frame in frames:
            print(f"\n{label}")
            frame.show(20, truncate=False)
    text = buffer.getvalue().rstrip() + "\n"
    print(text)
    (OUTPUT / f"{filename}.txt").write_text(text, encoding="utf-8")


def save_csv(filename, frame):
    with (OUTPUT / f"{filename}.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(frame.columns)
        writer.writerows(frame.collect())


def main():
    OUTPUT.mkdir(exist_ok=True)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("goit-de-hw-03")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        # 1. Read each CSV separately. Decimal prices avoid floating-point errors.
        schemas = {
            "users": T.StructType([
                T.StructField("user_id", T.IntegerType()),
                T.StructField("name", T.StringType()),
                T.StructField("age", T.IntegerType()),
                T.StructField("email", T.StringType()),
            ]),
            "purchases": T.StructType([
                T.StructField("purchase_id", T.IntegerType()),
                T.StructField("user_id", T.IntegerType()),
                T.StructField("product_id", T.IntegerType()),
                T.StructField("date", T.DateType()),
                T.StructField("quantity", T.IntegerType()),
            ]),
            "products": T.StructType([
                T.StructField("product_id", T.IntegerType()),
                T.StructField("product_name", T.StringType()),
                T.StructField("category", T.StringType()),
                T.StructField("price", T.DecimalType(12, 2)),
            ]),
        }
        for name, schema in schemas.items():
            with (ROOT / "data" / f"{name}.csv").open(encoding="utf-8-sig", newline="") as file:
                header = next(csv.reader(file))
            if header != schema.fieldNames():
                raise ValueError(f"Unexpected columns in {name}.csv: {header}")
        raw = {
            name: spark.read.option("header", True)
            .option("ignoreLeadingWhiteSpace", True)
            .option("ignoreTrailingWhiteSpace", True)
            .schema(schema).csv(str(ROOT / "data" / f"{name}.csv"))
            for name, schema in schemas.items()
        }
        show_stage("p1_loaded", "1. Read CSV files (first 20 rows)", list(raw.items()))

        # 2. Remove rows with a missing value in ANY column of each dataset.
        clean = {name: frame.dropna(how="any") for name, frame in raw.items()}
        counts = []
        for name in raw:
            before, after = raw[name].count(), clean[name].count()
            counts.append((name, before, after, before - after))
        cleaning = spark.createDataFrame(
            counts, "dataset string, rows_before long, rows_after long, rows_removed long"
        ).orderBy("dataset")
        show_stage("p2_cleaned", "2. Remove missing values", [("Row counts", cleaning)] + list(clean.items()))
        save_csv("p2_cleaning_counts", cleaning)
        users, purchases, products = (clean[name] for name in ("users", "purchases", "products"))
        purchase_details = purchases.join(products, "product_id", "inner").withColumn(
            "purchase_amount", F.col("quantity") * F.col("price")
        )

        # 3. Total spending = sum(quantity * price), grouped by category.
        totals = purchase_details.groupBy("category").agg(
            F.sum("purchase_amount").alias("total_spending")
        ).orderBy(F.desc("total_spending"), "category")
        show_stage("p3_category_totals", "3. Total spending by category (all ages)", [("Category totals", totals)])
        save_csv("p3_category_totals", totals)

        # 4. between includes both 18 and 25.
        young_purchases = purchase_details.join(
            users.filter(F.col("age").between(18, 25)), "user_id", "inner"
        )
        young_totals = young_purchases.groupBy("category").agg(
            F.sum("purchase_amount").alias("total_spending")
        )
        ordered_young = young_totals.orderBy(F.desc("total_spending"), "category")
        show_stage("p4_age_18_25_totals", "4. Spending by category, age 18-25 inclusive", [("Category totals", ordered_young)])
        save_csv("p4_age_18_25_totals", ordered_young)

        # 5. The denominator is spending across ALL categories within this age group.
        denominator = young_totals.agg(F.sum("total_spending").alias("age_group_spending"))
        shares = young_totals.crossJoin(denominator).withColumn(
            "spending_percentage",
            F.when(
                F.col("age_group_spending") != 0,
                F.round(F.col("total_spending") / F.col("age_group_spending") * 100, 2),
            ),
        ).select("category", "total_spending", "spending_percentage")
        # Rank by unrounded spending; rounding must not change the top three.
        ordered_shares = shares.orderBy(F.desc("total_spending"), "category")
        show_stage("p5_age_18_25_shares", "5. Category share of total spending, age 18-25 (%)", [("Spending percentages", ordered_shares)])
        save_csv("p5_age_18_25_shares", ordered_shares)

        # 6. Top three categories, with percentages rounded to two decimal places.
        top_three = ordered_shares.limit(3)
        show_stage("p6_top3_categories", "6. Top 3 categories by spending share, age 18-25", [("Top three", top_three)])
        save_csv("p6_top3_categories", top_three)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
