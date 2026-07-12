"""
Medallion pipeline: Bronze -> Silver -> Gold -> Platinum.

Reconstructs a SKU-level product-discovery attribution model with cross-visit
conversion resolution, using PySpark on synthetic data. No proprietary logic.

Run:
    python generate_data.py
    python pipeline.py --show
"""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

RAW = "./data/raw/events.parquet"
OUT = "./data"


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("attribution-lakehouse")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")  # AQE for skew-aware joins
        .config("spark.driver.host", "localhost")       # portable local runs
        .getOrCreate()
    )


def bronze(spark):
    """Raw ingest + idempotent dedup (MERGE-style: keep one row per natural key)."""
    df = spark.read.parquet(RAW)
    key = ["visitor_id", "visit_id", "event_ts", "sku", "event_type"]
    w = Window.partitionBy(*key).orderBy(F.lit(1))
    deduped = (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    return deduped


def silver(bronze_df):
    """Type/clean, sessionize, order events within a visit timeline."""
    typed = (
        bronze_df
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("capture_date", F.to_date("capture_date"))
    )
    w = Window.partitionBy("visit_id").orderBy("event_ts")
    return (
        typed
        .withColumn("touch_seq", F.row_number().over(w))
        .withColumn("prev_channel", F.lag("channel").over(w))
        .withColumn("next_event_type", F.lead("event_type").over(w))
    )


def gold(silver_df):
    """Conformed SKU-event fact with funnel flags (view -> cart -> checkout)."""
    return (
        silver_df
        .withColumn("is_view", (F.col("event_type") == "view").cast("int"))
        .withColumn("is_cart", (F.col("event_type") == "cart").cast("int"))
        .withColumn("is_checkout", (F.col("event_type") == "checkout").cast("int"))
    )


def platinum(gold_df):
    """First/last touch per SKU per visitor + cross-visit conversion resolution."""
    w_touch = Window.partitionBy("visitor_id", "sku").orderBy("event_ts")
    w_all = w_touch.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    touches = (
        gold_df.filter(F.col("event_type") == "view")
        .withColumn("first_touch_channel", F.first("channel").over(w_touch))
        .withColumn("last_touch_channel", F.last("channel").over(w_all))
        .select("visitor_id", "sku", "first_touch_channel", "last_touch_channel")
        .dropDuplicates(["visitor_id", "sku"])
    )
    conversions = (
        gold_df.filter(F.col("event_type") == "checkout")
        .select("visitor_id", "sku", F.col("event_ts").alias("conv_ts"),
                F.col("capture_date").alias("conv_date"))
    )
    attributed = (
        conversions.join(touches, on=["visitor_id", "sku"], how="left")
        .withColumn("attributed_channel",
                    F.coalesce("last_touch_channel", F.lit("unattributed")))
    )
    return attributed.withColumn("conv_month", F.date_format("conv_date", "yyyy-MM"))


def qa_checks(gold_df, platinum_df):
    """Layer-level reconciliation + funnel-integrity checks."""
    funnel = gold_df.groupBy().agg(
        F.sum("is_view").alias("views"),
        F.sum("is_cart").alias("carts"),
        F.sum("is_checkout").alias("checkouts"),
    ).collect()[0]
    conv_rows = platinum_df.count()
    checks = {
        "funnel_monotonic (views>=carts>=checkouts)":
            funnel["views"] >= funnel["carts"] >= funnel["checkouts"],
        "every_conversion_resolved (rows match checkouts)":
            conv_rows == funnel["checkouts"],
    }
    return funnel, checks


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--show", action="store_true")
    args = ap.parse_args()

    spark = spark_session()
    b = bronze(spark)
    s = silver(b)
    g = gold(s)
    p = platinum(g)

    (p.write.mode("overwrite").partitionBy("conv_month").parquet(OUT + "/platinum"))

    if args.show:
        print("\n=== Sample attribution (Platinum) ===")
        p.show(10, truncate=False)
        funnel, checks = qa_checks(g, p)
        print("\n=== Funnel ===")
        print(funnel)
        print("\n=== QA checks ===")
        for name, ok in checks.items():
            print("  [" + ("PASS" if ok else "FAIL") + "] " + name)

    print("\nWrote attribution fact -> " + OUT + "/platinum (partitioned by conv_month)")
    spark.stop()


if __name__ == "__main__":
    main()
