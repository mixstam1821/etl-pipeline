# ⚙️ PySpark ETL Pipeline

A clean, real-world **Extract → Transform → Load** pipeline built with PySpark and SQL. Processes raw orders data into analytics-ready parquet tables — the same pattern used in production AWS pipelines.

---

## 🏗️ Pipeline Architecture

```
RAW DATA (CSV)
     │
     ▼
┌─────────────┐
│   EXTRACT   │  Read CSV / JSON / Parquet
└─────────────┘
     │
     ▼
┌─────────────┐
│   CLEAN     │  Drop nulls, fix casing, remove invalid rows
└─────────────┘
     │
     ▼
┌─────────────┐
│   ENRICH    │  Add year/month, amount_category, is_completed flag
└─────────────┘
     │
     ▼
┌─────────────┐
│  AGGREGATE  │  Spark SQL → monthly revenue by country
└─────────────┘
     │
     ▼
┌─────────────┐
│    LOAD     │  Write partitioned Parquet (ready for Athena/Glue)
└─────────────┘
```

---

## 🔧 What The Pipeline Does

### Extract
- Reads raw CSV (or JSON/Parquet)
- Auto-detects schema

### Transform
**Step 1 — Clean:**
- Drops rows with null `order_id`, `customer_id`, or `amount`
- Removes negative amounts
- Standardizes `status` to lowercase

**Step 2 — Enrich:**
- Extracts `order_year` and `order_month` from date
- Adds `amount_category`: small / medium / large
- Adds `is_completed` boolean flag

**Step 3 — Aggregate (Spark SQL):**
```sql
SELECT
    order_year, order_month, country,
    COUNT(order_id)          AS total_orders,
    SUM(amount)              AS total_revenue,
    ROUND(AVG(amount), 2)    AS avg_order_value,
    ...completion_rate_pct
FROM orders_clean
GROUP BY order_year, order_month, country
```

### Load
- Writes clean orders as **partitioned Parquet** by year/month
- Writes aggregated summary as Parquet
- Ready to be queried directly by **AWS Athena**

---

## 📁 Project Structure

```
etl-pipeline/
│
├── src/
│   └── etl_pipeline.py       # Main pipeline
│
├── data/
│   └── raw_orders.csv        # Sample raw data (messy, realistic)
│
├── output/                   # Generated parquet files
│   ├── orders_clean/         # Partitioned by year/month
│   └── orders_summary/       # Aggregated table
│
├── logs/
│   └── etl_pipeline.log      # Pipeline run logs
│
├── requirements.txt
└── README.md
```

---

## ⚙️ Setup & Run

```bash
# Install dependencies
pip install -r requirements.txt

# Create folders
mkdir -p logs output

export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))

# Run the pipeline
python src/etl_pipeline.py
```

---

## 📊 Example Output

```
============================================================
       ETL PIPELINE SUMMARY
============================================================

📦 Clean Orders: 21 rows
📊 Aggregated Summary: 6 rows

──────────────────────────────────────────────────────────
  MONTHLY REVENUE BY COUNTRY
──────────────────────────────────────────────────────────
+----------+-----------+-------+------------+-------------+-----------------+-----------------+--------------------+
|order_year|order_month|country|total_orders|total_revenue|avg_order_value  |completed_orders |completion_rate_pct |
+----------+-----------+-------+------------+-------------+-----------------+-----------------+--------------------+
|2024      |1          |Germany|6           |2576.24      |429.37           |5                |83.33               |
|2024      |1          |Greece |4           |415.23       |103.81           |2                |50.0                |
|2024      |1          |France |2           |446.5        |223.25           |1                |50.0                |
|2024      |2          |Germany|4           |3095.0       |773.75           |4                |100.0               |
...
```

---

## ☁️ AWS Production Version

This exact pipeline maps directly to AWS:

```
S3 (raw CSV)
    ↓
AWS Glue Job (runs this ETL script)
    ↓
S3 (partitioned Parquet output)
    ↓
AWS Glue Crawler (registers schema)
    ↓
Amazon Athena (SQL queries on top)
    ↓
QuickSight / BI Dashboard
```

To switch from local to S3, just change the paths:
```python
# Local
df_raw = extract(spark, "data/raw_orders.csv")

# AWS S3
df_raw = extract(spark, "s3://your-bucket/raw/orders.csv")
```

---

## 💡 Key Concepts Demonstrated

- ETL pipeline structure (Extract → Transform → Load)
- PySpark DataFrame transformations
- Spark SQL aggregations
- Parquet partitioning for query performance
- Pipeline logging
- Handling messy real-world data (nulls, inconsistent casing, negative values)

---

## 📄 License

MIT
