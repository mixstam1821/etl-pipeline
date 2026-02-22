"""
PySpark ETL Pipeline
====================
A simple but real ETL pipeline that:
  1. EXTRACTS raw data from a source (local/S3)
  2. TRANSFORMS it using PySpark + SQL
  3. LOADS the clean data to a target (local/S3 parquet)

Simulates a real-world orders analytics pipeline.

Author: Your Name
Tools: PySpark, SQL, Python
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, DateType
import logging
import os
import time
from datetime import datetime

# ─────────────────────────────────────────────
# LOGGING SETUP
# ─────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("logs/etl_pipeline.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# SPARK SESSION
# ─────────────────────────────────────────────

def create_spark_session(app_name="ETL_Pipeline"):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.repl.eagerEval.enabled", True)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ─────────────────────────────────────────────
# EXTRACT
# ─────────────────────────────────────────────

def extract(spark, input_path: str, file_format: str = "csv"):
    """
    Extract raw data from source.
    Supports: csv, json, parquet

    In production (AWS): replace input_path with s3://your-bucket/raw/
    """
    logger.info(f"📥 EXTRACT: Reading {file_format} from {input_path}")
    start = time.time()

    if file_format == "csv":
        df = (spark.read
              .option("header", "true")
              .option("inferSchema", "true")
              .csv(input_path))
    elif file_format == "json":
        df = spark.read.option("multiline", "true").json(input_path)
    elif file_format == "parquet":
        df = spark.read.parquet(input_path)
    else:
        raise ValueError(f"Unsupported format: {file_format}")

    row_count = df.count()
    elapsed = round(time.time() - start, 2)
    logger.info(f"✅ Extracted {row_count} rows in {elapsed}s")

    return df


# ─────────────────────────────────────────────
# TRANSFORM
# ─────────────────────────────────────────────

def clean(df):
    """
    Step 1 - Clean raw data:
    - Drop rows where critical fields are null
    - Trim whitespace from strings
    - Standardize status to lowercase
    """
    logger.info("🔧 TRANSFORM Step 1: Cleaning data...")

    df_clean = (df
        .dropna(subset=["order_id", "customer_id", "amount"])
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("country", F.trim(F.col("country")))
        .filter(F.col("amount") > 0)
    )

    dropped = df.count() - df_clean.count()
    logger.info(f"   Dropped {dropped} invalid rows")
    return df_clean


def enrich(df):
    """
    Step 2 - Enrich data with new calculated columns:
    - order_year, order_month extracted from order_date
    - amount_category: small / medium / large
    - is_completed flag
    """
    logger.info("🔧 TRANSFORM Step 2: Enriching data...")

    df_enriched = (df
        .withColumn("order_year",  F.year(F.col("order_date")))
        .withColumn("order_month", F.month(F.col("order_date")))
        .withColumn("amount_category",
            F.when(F.col("amount") < 100,  "small")
             .when(F.col("amount") < 500,  "medium")
             .otherwise("large")
        )
        .withColumn("is_completed",
            F.when(F.col("status") == "completed", True).otherwise(False)
        )
    )

    return df_enriched


def aggregate(df, spark):
    """
    Step 3 - Aggregate using Spark SQL:
    - Monthly revenue per country
    - Completion rate per country
    - Average order value per country

    This is the kind of transformation that feeds a BI dashboard or Athena table.
    """
    logger.info("🔧 TRANSFORM Step 3: Aggregating with SQL...")

    df.createOrReplaceTempView("orders_clean")

    df_agg = spark.sql("""
        SELECT
            order_year,
            order_month,
            country,
            COUNT(order_id)                                      AS total_orders,
            SUM(amount)                                          AS total_revenue,
            ROUND(AVG(amount), 2)                                AS avg_order_value,
            SUM(CASE WHEN is_completed THEN 1 ELSE 0 END)        AS completed_orders,
            ROUND(
                SUM(CASE WHEN is_completed THEN 1 ELSE 0 END) * 100.0
                / COUNT(order_id), 2
            )                                                    AS completion_rate_pct
        FROM orders_clean
        WHERE order_year IS NOT NULL
          AND order_month IS NOT NULL
        GROUP BY
            order_year,
            order_month,
            country
        ORDER BY
            order_year,
            order_month,
            total_revenue DESC
    """)

    return df_agg


def transform(df, spark):
    """
    Master transform function — runs all steps in sequence.
    """
    logger.info("⚙️  Starting TRANSFORM phase...")
    start = time.time()

    df = clean(df)
    df = enrich(df)
    df_agg = aggregate(df, spark)

    elapsed = round(time.time() - start, 2)
    logger.info(f"✅ Transform complete in {elapsed}s")

    return df, df_agg


# ─────────────────────────────────────────────
# LOAD
# ─────────────────────────────────────────────

def load(df_clean, df_agg, output_dir: str = "output"):
    """
    Load transformed data to output (local parquet).

    In production (AWS):
      - Replace output_dir with s3://your-bucket/processed/
      - Glue crawler will pick up the parquet and register it in Athena
      - Partition by year/month for query efficiency
    """
    logger.info(f"📤 LOAD: Writing output to {output_dir}...")
    start = time.time()

    # Clean orders — partitioned by year and month (same as you'd do on S3/Athena)
    clean_path = os.path.join(output_dir, "orders_clean")
    (df_clean
        .write
        .mode("overwrite")
        .partitionBy("order_year", "order_month")
        .parquet(clean_path)
    )
    logger.info(f"   ✅ Clean orders written to {clean_path}")

    # Aggregated summary table
    agg_path = os.path.join(output_dir, "orders_summary")
    (df_agg
        .write
        .mode("overwrite")
        .parquet(agg_path)
    )
    logger.info(f"   ✅ Aggregated summary written to {agg_path}")

    elapsed = round(time.time() - start, 2)
    logger.info(f"✅ Load complete in {elapsed}s")


# ─────────────────────────────────────────────
# PIPELINE SUMMARY
# ─────────────────────────────────────────────

def print_summary(df_clean, df_agg):
    """Print a readable summary of the pipeline results."""

    print("\n" + "="*60)
    print("       ETL PIPELINE SUMMARY")
    print("="*60)
    print(f"\n📦 Clean Orders: {df_clean.count()} rows")
    print(f"📊 Aggregated Summary: {df_agg.count()} rows\n")

    print("─"*60)
    print("  MONTHLY REVENUE BY COUNTRY")
    print("─"*60)
    df_agg.show(truncate=False)

    print("─"*60)
    print("  SAMPLE CLEAN ORDERS (first 5)")
    print("─"*60)
    df_clean.select(
        "order_id", "customer_id", "amount",
        "status", "country", "amount_category", "is_completed"
    ).show(5, truncate=False)

    print("="*60 + "\n")


# ─────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────

if __name__ == "__main__":
    logger.info("🚀 Starting ETL Pipeline...")
    pipeline_start = time.time()

    os.makedirs("logs", exist_ok=True)
    os.makedirs("output", exist_ok=True)

    spark = create_spark_session()

    # ── EXTRACT ──
    # Change this path to your own file or S3 path
    # For S3: "s3://your-bucket/raw/orders.csv"
    df_raw = extract(spark, "data/raw_orders.csv", file_format="csv")

    # ── TRANSFORM ──
    df_clean, df_agg = transform(df_raw, spark)

    # ── LOAD ──
    load(df_clean, df_agg, output_dir="output")

    # ── SUMMARY ──
    print_summary(df_clean, df_agg)

    total_time = round(time.time() - pipeline_start, 2)
    logger.info(f"🏁 Pipeline finished in {total_time}s")

    spark.stop()
