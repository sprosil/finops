# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # FinOps Detective: synthetic data generator
# MAGIC
# MAGIC Creates **synthetic** (fake but realistic) Databricks cost data for a fictional company, *Acme Analytics*,
# MAGIC covering **May–October 2026**. The tables mirror a subset of the columns of the real system tables, so every
# MAGIC detection query you write against them also runs on `system.billing.*` / `system.query.history` by changing
# MAGIC only the table names.
# MAGIC
# MAGIC | Synthetic table | Mirrors |
# MAGIC |---|---|
# MAGIC | `billing_usage` | `system.billing.usage` |
# MAGIC | `list_prices` | `system.billing.list_prices` |
# MAGIC | `query_history` | `system.query.history` |
# MAGIC
# MAGIC Five cost leaks are **planted** in the data. The answer key is at the bottom of the notebook (spoilers!).
# MAGIC
# MAGIC **Simplifications (state these in the article):**
# MAGIC * DBU prices are illustrative, not official list prices.
# MAGIC * Only a subset of columns is generated.
# MAGIC * Job usage is one billing record per run; the real table splits usage into hourly records.
# MAGIC
# MAGIC Runs on **Databricks Free Edition** (serverless, Python). Takes about a minute.

# COMMAND ----------

# Widgets: where the tables are written
dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "finops_demo", "Schema")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
TARGET = f"{CATALOG}.{SCHEMA}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TARGET}")
print(f"Writing tables to {TARGET}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration: the fictional company

# COMMAND ----------

import random
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal

SEED = 42                      # same seed -> same data every run (reproducible article numbers)
rng = random.Random(SEED)

START_DATE = date(2026, 5, 1)
END_DATE = date(2026, 10, 31)
ACCOUNT_ID = "acc-0000-acme-demo"
WORKSPACE_ID = "1234567890123456"
CLOUD = "AWS"
DOMAIN = "acme.example"

# Leak #4: a runaway job on one weekend
SPIKE_DAYS = {date(2026, 9, 12), date(2026, 9, 13)}

# Illustrative USD prices per DBU (NOT official list prices)
SKU_JOBS = "PREMIUM_JOBS_COMPUTE"
SKU_ALL_PURPOSE = "PREMIUM_ALL_PURPOSE_COMPUTE"
SKU_SQL = "PREMIUM_SERVERLESS_SQL_COMPUTE"
PRICES = {SKU_JOBS: 0.15, SKU_ALL_PURPOSE: 0.55, SKU_SQL: 0.70}
PRODUCT_BY_SKU = {SKU_JOBS: "JOBS", SKU_ALL_PURPOSE: "ALL_PURPOSE", SKU_SQL: "SQL"}

#   8 Scheduled jobs.
#   runs_per_day: evenly spaced runs; "weekly" = Mondays only
#   dbu_per_run:  average DBUs per run (+/- noise, plus slow data growth)
#   team=None:    the workload has NO cost-allocation tag
JOBS = [
    dict(job_id="1001", name="daily_sales_etl",          team="finance",      run_as="svc-finance",   runs_per_day=1,        first_hour=2, dbu_per_run=120, minutes=45, sku=SKU_JOBS),
    dict(job_id="1002", name="marketing_attribution",    team="marketing",    run_as="svc-marketing", runs_per_day=1,        first_hour=3, dbu_per_run=150, minutes=60, sku=SKU_JOBS),
    dict(job_id="1003", name="crm_contacts_sync",        team="marketing",    run_as="svc-marketing", runs_per_day=288,      first_hour=0, dbu_per_run=1.0, minutes=3,  sku=SKU_JOBS),         # leak 1 (runs_per_day=288)
    dict(job_id="1004", name="feature_store_refresh",    team="data_science", run_as="svc-ds",        runs_per_day=4,        first_hour=1, dbu_per_run=40,  minutes=20, sku=SKU_JOBS),         # leak 4 (spike)
    dict(job_id="1005", name="churn_model_training",     team="data_science", run_as="eleni.p",       runs_per_day="weekly", first_hour=5, dbu_per_run=600, minutes=180, sku=SKU_JOBS),
    dict(job_id="1006", name="finance_daily_pnl_report", team="finance",      run_as="maria.d",       runs_per_day=1,        first_hour=6, dbu_per_run=80,  minutes=40, sku=SKU_ALL_PURPOSE),  # leak 5 (sku=SKU_ALL_PURPOSE)
    dict(job_id="1007", name="adhoc_export_v2",          team=None,           run_as="giorgos.m",     runs_per_day=6,        first_hour=0, dbu_per_run=25,  minutes=15, sku=SKU_JOBS),         # leak 2 (team = None)
    dict(job_id="1008", name="tmp_backfill_2025",        team=None,           run_as="svc-platform",  runs_per_day=2,        first_hour=0, dbu_per_run=100, minutes=50, sku=SKU_JOBS),         # leak 2 (team = None)
]

# 3 Serverless SQL warehouses: DBUs per hour while running
WAREHOUSES = {
    "wh-bi-prod":   dict(team="finance",      dbu_per_hour=12),  # Small
    "wh-analytics": dict(team="data_science", dbu_per_hour=12),  # Small
    "wh-adhoc":     dict(team="marketing",    dbu_per_hour=24),  # Medium: upsized "because queries were slow"
}

# 8 SQL users: (user, warehouse, typical weekday query count) -- which warehouse each one uses & how many queries they run per day
USERS = [
    ("maria.d",           "wh-bi-prod",   12),
    ("kostas.a",          "wh-bi-prod",   15),
    ("svc-bi-dashboards", "wh-bi-prod",   60),
    ("eleni.p",           "wh-analytics", 20),
    ("dimitris.t",        "wh-analytics", 18),
    ("anna.l",            "wh-adhoc",     14),
    ("giorgos.m",         "wh-adhoc",     10),
    ("nikos.k",           "wh-adhoc",     8),   # + heavy full scans, leak 3
]

GB = 1024 ** 3
MB = 1024 ** 2

# Normal queries: (statement_text, read_bytes range, produced_rows range, duration_ms range)
NORMAL_QUERIES = [
    ("SELECT region, SUM(amount) FROM sales.transactions WHERE order_date = current_date() - 1 GROUP BY region", (200 * MB, 2 * GB), (5, 20), (1_500, 9_000)),
    ("SELECT * FROM finance.daily_pnl WHERE report_date >= date_sub(current_date(), 7)",                     (10 * MB, 80 * MB), (50, 400), (400, 2_500)),
    ("SELECT campaign_id, COUNT(*) FROM marketing.events WHERE event_date = current_date() - 1 GROUP BY 1", (300 * MB, 3 * GB), (20, 300), (2_000, 12_000)),
    ("SELECT customer_id, churn_score FROM ml.churn_scores WHERE score_date = current_date() ORDER BY 2 DESC LIMIT 500", (50 * MB, 400 * MB), (500, 500), (800, 4_000)),
    ("SELECT product_id, AVG(price) FROM sales.products GROUP BY product_id",                                (5 * MB, 50 * MB), (1_000, 5_000), (300, 1_800)),
    ("SELECT COUNT(DISTINCT customer_id) FROM sales.transactions WHERE order_date >= date_sub(current_date(), 30)", (1 * GB, 6 * GB), (1, 1), (4_000, 20_000)),
]

# Leak 3: full-table scans with filters on non-partition columns that return a handful of rows
FULL_SCAN_QUERIES = [
    "SELECT * FROM sales.transactions WHERE customer_email = '{email}'",
    "SELECT * FROM marketing.events WHERE lower(utm_source) LIKE '%{src}%'",
    "SELECT * FROM sales.transactions WHERE CAST(order_id AS STRING) = '{oid}'",
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Generators

# COMMAND ----------

# days: returns the dates from 1 May to 31 October, one at a time.
def days():
    d = START_DATE
    while d <= END_DATE:
        yield d
        d += timedelta(days=1)

TOTAL_DAYS = (END_DATE - START_DATE).days + 1

def user_email(name):
    return f"{name}@{DOMAIN}"

# new_id() creates unique IDs from the seeded rng, so the IDs are also identical on every run.
def new_id():
    return str(uuid.UUID(int=rng.getrandbits(128)))

# usage_row(...) builds one row of the billing table with the columns in the right order. The structs (usage_metadata, identity_metadata) are written as Python tuples and custom_tags as a dictionary.
def usage_row(start_ts, end_ts, sku, qty, run_as, tags, job_id=None, job_run_id=None, warehouse_id=None):
    return (
        new_id(), ACCOUNT_ID, WORKSPACE_ID, sku, CLOUD,
        start_ts, end_ts, start_ts.date(),
        tags, "DBU", Decimal(f"{qty:.6f}"),
        (job_id, job_run_id, warehouse_id),
        (user_email(run_as),),
        PRODUCT_BY_SKU[sku], "ORIGINAL",
    )

# run_times(job, d): when a job runs on a given day
def run_times(job, d):
    """Start times of a job's runs on day d."""
    rpd = job["runs_per_day"]
    if rpd == "weekly":     # weekly = only on Mondays
        return [datetime(d.year, d.month, d.day, job["first_hour"])] if d.weekday() == 0 else []
    if job["job_id"] == "1004" and d in SPIKE_DAYS:
        rpd = 96  # leak 4: it runs 96 times instead of 4 (a bad deploy put the job in a 15-minute loop for the weekend)
    step = timedelta(minutes=24 * 60 / rpd)     # the runs are spread evenly across 24 hours. For 288 runs, that's one every 5 minutes.
    first = datetime(d.year, d.month, d.day, job["first_hour"])
    if rpd > 1:
        first = datetime(d.year, d.month, d.day)
    return [first + i * step for i in range(rpd)]

# For every day, every job and every run, it creates one billing row:
def build_job_usage():
    rows = []
    for i, d in enumerate(days()):
        growth = 1 + 0.15 * i / TOTAL_DAYS          # data volumes grow ~15% over the period, so jobs cost a little more each month. You can see this in your output, where JOBS rises month after month.
        for job in JOBS:
            tags = {"team": job["team"]} if job["team"] else {}
            for start in run_times(job, d):
                qty = job["dbu_per_run"] * growth * rng.uniform(0.8, 1.25) # uniform(0.8, 1.25) adds ±20% noise, so two runs cost exactly the same, just like in real life.
                end = start + timedelta(minutes=job["minutes"] * rng.uniform(0.85, 1.2))
                rows.append(usage_row(start, end, job["sku"], qty, job["run_as"], tags,
                                      job_id=job["job_id"], job_run_id=new_id()[:12]))
    return rows


def build_query_history():
    rows = []
    for d in days():
        weekend = d.weekday() >= 5
        for user, wh, per_day in USERS:
            n = rng.randint(0, 2) if weekend else max(0, int(rng.gauss(per_day, per_day * 0.2)))
            for _ in range(n):
                text, rb, pr, dur = rng.choice(NORMAL_QUERIES)
                rows.append(query_row(d, user, wh, text, rng.randint(*rb), rng.randint(*pr), rng.randint(*dur)))
            if user == "nikos.k" and not weekend:   # leak 3
                for _ in range(rng.randint(30, 45)):
                    text = rng.choice(FULL_SCAN_QUERIES).format(
                        email=f"customer{rng.randint(1, 99999)}@mail.example",
                        src=rng.choice(["google", "facebook", "newsletter", "tiktok"]),
                        oid=rng.randint(10**8, 10**9),
                    )
                    rows.append(query_row(d, user, wh, text,
                                          rng.randint(180 * GB, 420 * GB),
                                          rng.randint(1, 50),
                                          rng.randint(3 * 60_000, 8 * 60_000)))
    return rows


def query_row(d, user, wh, text, read_bytes, produced_rows, duration_ms):
    start = datetime(d.year, d.month, d.day, rng.randint(8, 18), rng.randint(0, 59), rng.randint(0, 59))
    end = start + timedelta(milliseconds=duration_ms)
    read_rows = int(read_bytes / rng.uniform(80, 200))  # ~80-200 bytes per row
    return (
        new_id(), WORKSPACE_ID, user_email(user), text, "SELECT", "FINISHED",
        ("WAREHOUSE", wh),
        start, end, duration_ms, read_bytes, read_rows, produced_rows,
    )


def build_warehouse_usage(query_rows):
    """Bill each warehouse per hour: busy time + ~10 min auto-stop idle, capped at 1 hour."""
    busy = {}  # (warehouse, hour) -> busy seconds
    for r in query_rows:
        wh, start, duration_ms = r[6][1], r[7], r[9]
        hour = start.replace(minute=0, second=0, microsecond=0)
        busy[(wh, hour)] = busy.get((wh, hour), 0) + duration_ms / 1000
    rows = []
    for (wh, hour), secs in sorted(busy.items()):
        cfg = WAREHOUSES[wh]
        fraction = min(1.0, secs / 3600 + 10 / 60)
        qty = cfg["dbu_per_hour"] * fraction
        rows.append(usage_row(hour, hour + timedelta(hours=1), SKU_SQL, qty,
                              "system", {"team": cfg["team"]}, warehouse_id=wh))
    return rows

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Generate and write the tables

# COMMAND ----------

from pyspark.sql.types import (StructType, StructField, StringType, TimestampType, DateType,
                               MapType, DecimalType, LongType, IntegerType)

usage_schema = StructType([
    StructField("record_id", StringType()),
    StructField("account_id", StringType()),
    StructField("workspace_id", StringType()),
    StructField("sku_name", StringType()),
    StructField("cloud", StringType()),
    StructField("usage_start_time", TimestampType()),
    StructField("usage_end_time", TimestampType()),
    StructField("usage_date", DateType()),
    StructField("custom_tags", MapType(StringType(), StringType())),
    StructField("usage_unit", StringType()),
    StructField("usage_quantity", DecimalType(38, 6)),
    StructField("usage_metadata", StructType([
        StructField("job_id", StringType()),
        StructField("job_run_id", StringType()),
        StructField("warehouse_id", StringType()),
    ])),
    StructField("identity_metadata", StructType([
        StructField("run_as", StringType()),
    ])),
    StructField("billing_origin_product", StringType()),
    StructField("record_type", StringType()),
])

query_schema = StructType([
    StructField("statement_id", StringType()),
    StructField("workspace_id", StringType()),
    StructField("executed_by", StringType()),
    StructField("statement_text", StringType()),
    StructField("statement_type", StringType()),
    StructField("execution_status", StringType()),
    StructField("compute", StructType([
        StructField("type", StringType()),
        StructField("warehouse_id", StringType()),
    ])),
    StructField("start_time", TimestampType()),
    StructField("end_time", TimestampType()),
    StructField("total_duration_ms", LongType()),
    StructField("read_bytes", LongType()),
    StructField("read_rows", LongType()),
    StructField("produced_rows", LongType()),
])

price_schema = StructType([
    StructField("price_start_time", TimestampType()),
    StructField("price_end_time", TimestampType()),
    StructField("account_id", StringType()),
    StructField("sku_name", StringType()),
    StructField("cloud", StringType()),
    StructField("currency_code", StringType()),
    StructField("usage_unit", StringType()),
    StructField("pricing", StructType([
        StructField("default", DecimalType(30, 18)),
        StructField("effective_list", StructType([
            StructField("default", DecimalType(30, 18)),
        ])),
    ])),
])

query_rows = build_query_history()
usage_rows = build_job_usage() + build_warehouse_usage(query_rows)
price_rows = [
    (datetime(2025, 1, 1), None, ACCOUNT_ID, sku, CLOUD, "USD", "DBU",
     (Decimal(str(p)), (Decimal(str(p)),)))
    for sku, p in PRICES.items()
]

def write(rows, schema, table):
    (spark.createDataFrame(rows, schema)
          .write.mode("overwrite").option("overwriteSchema", "true")
          .saveAsTable(f"{TARGET}.{table}"))
    print(f"{TARGET}.{table}: {len(rows):,} rows")

write(usage_rows, usage_schema, "billing_usage")
write(query_rows, query_schema, "query_history")
write(price_rows, price_schema, "list_prices")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Sanity check: monthly cost per product

# COMMAND ----------

display(spark.sql(f"""
  SELECT date_trunc('MONTH', u.usage_date)                          AS month,
         u.billing_origin_product,
         ROUND(SUM(u.usage_quantity * p.pricing.effective_list.default), 0) AS cost_usd
  FROM {TARGET}.billing_usage u
  JOIN {TARGET}.list_prices p
    ON u.sku_name = p.sku_name
   AND u.usage_start_time >= p.price_start_time
   AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
  GROUP BY ALL
  ORDER BY month, billing_origin_product
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Answer key (spoilers!)
# MAGIC
# MAGIC | # | Leak | Where it hides | Signal to detect it |
# MAGIC |---|---|---|---|
# MAGIC | 1 | **Over-scheduled job**: `crm_contacts_sync` runs every 5 minutes, but the CRM updates once a day | `billing_usage`, job `1003` | Runs per day per job: 288 small runs add up to the 2nd most expensive job |
# MAGIC | 2 | **Untagged spend**: `adhoc_export_v2` and `tmp_backfill_2025` have no `team` tag | `billing_usage.custom_tags` | `custom_tags['team'] IS NULL` → cost no team owns |
# MAGIC | 3 | **Full-table scans**: `nikos.k` runs `SELECT *` with non-partition filters on `wh-adhoc` (which was then upsized to Medium) | `query_history` | Huge `read_bytes` with tiny `produced_rows`, ranked by user |
# MAGIC | 4 | **Weekend runaway**: `feature_store_refresh` loops every 15 min on 12–13 Sep 2026 | `billing_usage`, job `1004` | Daily cost vs 7-day rolling average (e.g. > 3σ) |
# MAGIC | 5 | **Wrong compute type**: scheduled `finance_daily_pnl_report` runs on all-purpose compute | `billing_usage` with `usage_metadata.job_id` set and SKU `ALL_PURPOSE` | Job usage billed on an all-purpose SKU costs about 3.7x the jobs SKU price |