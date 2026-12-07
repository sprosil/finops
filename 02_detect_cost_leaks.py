# Databricks notebook source
# MAGIC %md
# MAGIC # FinOps Detective: finding the 5 cost leaks
# MAGIC Detection queries for the cost leaks planted by `finops_synthetic_data_generator`.
# MAGIC
# MAGIC The setup cell creates three views, and every query below reads only from them:
# MAGIC | View | `source = demo` | `source = system` |
# MAGIC |---|---|---|
# MAGIC | `v_usage_cost` | synthetic `billing_usage` + `list_prices` | `system.billing.usage` + `system.billing.list_prices` |
# MAGIC | `v_list_prices` | synthetic `list_prices` | `system.billing.list_prices` |
# MAGIC | `v_query_history` | synthetic `query_history` | `system.query.history` |
# MAGIC
# MAGIC Switch the **source** widget to `system` and re-run the setup cell to run the same queries on your real workspace. The queries reference `workspace.finops_demo`; if you change the catalog/schema widgets, find-and-replace that name in the SQL cells too.

# COMMAND ----------

dbutils.widgets.dropdown("source", "demo", ["demo", "system"], "Data source")
dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "finops_demo", "Schema")

# COMMAND ----------

SOURCE = dbutils.widgets.get("source")
TARGET = f"{dbutils.widgets.get('catalog')}.{dbutils.widgets.get('schema')}"

TABLES = {
    "demo":   dict(usage=f"{TARGET}.billing_usage", prices=f"{TARGET}.list_prices", queries=f"{TARGET}.query_history"),
    "system": dict(usage="system.billing.usage",    prices="system.billing.list_prices", queries="system.query.history"),
}[SOURCE]

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TARGET}")

spark.sql(f"""
CREATE OR REPLACE VIEW {TARGET}.v_list_prices AS
SELECT sku_name, cloud, currency_code, usage_unit, price_start_time, price_end_time, pricing
FROM {TABLES['prices']}
""")

# COMMAND ----------

# Cost = DBUs x the list price that was valid when the usage happened
spark.sql(f"""
CREATE OR REPLACE VIEW {TARGET}.v_usage_cost AS
SELECT u.usage_date,
       u.usage_start_time,
       u.sku_name,
       u.cloud,
       u.billing_origin_product,
       u.custom_tags,
       u.usage_metadata,
       u.identity_metadata,
       u.usage_quantity,
       u.usage_quantity * p.pricing.effective_list.default AS cost_usd
FROM {TABLES['usage']} u
LEFT JOIN {TABLES['prices']} p
  ON  u.sku_name   = p.sku_name
  AND u.cloud      = p.cloud
  AND u.usage_unit = p.usage_unit
  AND p.currency_code = 'USD'
  AND u.usage_start_time >= p.price_start_time
  AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
""")

spark.sql(f"""
CREATE OR REPLACE VIEW {TARGET}.v_query_history AS
SELECT statement_id, executed_by, statement_text, statement_type, execution_status,
       compute, start_time, total_duration_ms, read_bytes, produced_rows
FROM {TABLES['queries']}
""")

print(f"Views in {TARGET} now point to: {TABLES}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. The big picture: who spends what?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC         date_trunc('MONTH', usage_date)              AS month,
# MAGIC         COALESCE(custom_tags['team'], '(untagged)')  AS team,
# MAGIC         ROUND(SUM(cost_usd), 0)                      AS cost_usd
# MAGIC FROM workspace.finops_demo.v_usage_cost
# MAGIC GROUP BY ALL
# MAGIC ORDER BY month, cost_usd DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Leak 1: the job that runs far too often
# MAGIC Cheap runs look harmless one at a time. Count the runs per day and multiply.
# MAGIC *On real data:* join `system.lakeflow.jobs` on `job_id` to get job names.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     usage_metadata.job_id                                                     AS job_id,
# MAGIC     COUNT(DISTINCT usage_metadata.job_run_id)                                 AS runs,
# MAGIC     ROUND(COUNT(DISTINCT usage_metadata.job_run_id) / COUNT(DISTINCT usage_date), 1) AS avg_runs_per_day,
# MAGIC     ROUND(SUM(cost_usd) / COUNT(DISTINCT usage_metadata.job_run_id), 2)        AS cost_per_run_usd,
# MAGIC     ROUND(SUM(cost_usd), 0)                                                   AS total_cost_usd,
# MAGIC     CASE WHEN COUNT(DISTINCT usage_metadata.job_run_id) / COUNT(DISTINCT usage_date) >= 24
# MAGIC             THEN 'Runs hourly or more often: is that needed?' END                AS flag
# MAGIC FROM workspace.finops_demo.v_usage_cost
# MAGIC WHERE usage_metadata.job_id IS NOT NULL
# MAGIC GROUP BY 1
# MAGIC ORDER BY total_cost_usd DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Leak 2: money nobody owns (untagged spend)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     COALESCE(custom_tags['team'], '(untagged)')                   AS team,
# MAGIC     ROUND(SUM(cost_usd), 0)                                        AS cost_usd,
# MAGIC     ROUND(100 * SUM(cost_usd) / SUM(SUM(cost_usd)) OVER (), 1)     AS pct_of_total
# MAGIC FROM workspace.finops_demo.v_usage_cost
# MAGIC GROUP BY 1
# MAGIC ORDER BY cost_usd DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Who is behind the untagged spend?
# MAGIC SELECT 
# MAGIC     COALESCE(usage_metadata.job_id, usage_metadata.warehouse_id, '(other)') AS workload,
# MAGIC     identity_metadata.run_as                                                AS run_as,
# MAGIC     ROUND(SUM(cost_usd), 0)                                                 AS cost_usd
# MAGIC FROM workspace.finops_demo.v_usage_cost
# MAGIC WHERE custom_tags['team'] IS NULL
# MAGIC GROUP BY ALL
# MAGIC ORDER BY cost_usd DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Leak 3: reading terabytes to return a handful of rows
# MAGIC The signal: huge `read_bytes`, tiny `produced_rows`. *MB read per row returned* is the efficiency metric.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     executed_by,
# MAGIC     compute.warehouse_id                                                AS warehouse_id,
# MAGIC     COUNT(*)                                                            AS queries,
# MAGIC     ROUND(SUM(read_bytes) / POW(1024, 4), 1)                            AS tb_read,
# MAGIC     SUM(produced_rows)                                                  AS rows_returned,
# MAGIC     ROUND(SUM(read_bytes) / NULLIF(SUM(produced_rows), 0) / POW(1024, 2), 1) AS mb_read_per_row,
# MAGIC     ROUND(SUM(total_duration_ms) / 3600000, 1)                          AS warehouse_busy_hours
# MAGIC FROM workspace.finops_demo.v_query_history
# MAGIC WHERE execution_status = 'FINISHED' AND statement_type = 'SELECT'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY tb_read DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- The 10 most wasteful statements:
# MAGIC SELECT 
# MAGIC     executed_by,
# MAGIC     left(statement_text, 100)                 AS statement,
# MAGIC     ROUND(read_bytes / POW(1024, 3), 0)       AS gb_read,
# MAGIC     produced_rows,
# MAGIC     ROUND(total_duration_ms / 60000, 1)       AS minutes
# MAGIC FROM workspace.finops_demo.v_query_history
# MAGIC WHERE execution_status = 'FINISHED'
# MAGIC ORDER BY read_bytes / GREATEST(produced_rows, 1) DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Leak 4: the weekend nobody was watching
# MAGIC Compare each day with the 28 days before it. A z-score above 3 means "this day is very unusual".

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH daily AS (
# MAGIC     SELECT 
# MAGIC         usage_date, 
# MAGIC         SUM(cost_usd) AS cost_usd
# MAGIC     FROM workspace.finops_demo.v_usage_cost
# MAGIC     GROUP BY 1
# MAGIC ), scored AS (
# MAGIC     SELECT 
# MAGIC         usage_date,
# MAGIC         cost_usd,
# MAGIC         AVG(cost_usd)    OVER w AS avg_prev_28d,
# MAGIC         STDDEV(cost_usd) OVER w AS sd_prev_28d
# MAGIC     FROM daily
# MAGIC     WINDOW w AS (ORDER BY usage_date ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING)
# MAGIC )
# MAGIC SELECT 
# MAGIC     usage_date,
# MAGIC     date_format(usage_date, 'EEEE')                                  AS weekday,
# MAGIC     ROUND(cost_usd, 0)                                               AS cost_usd,
# MAGIC     ROUND(avg_prev_28d, 0)                                           AS avg_prev_28d,
# MAGIC     ROUND((cost_usd - avg_prev_28d) / NULLIF(sd_prev_28d, 0), 1)     AS z_score,
# MAGIC     CASE WHEN (cost_usd - avg_prev_28d) / NULLIF(sd_prev_28d, 0) > 3 
# MAGIC             THEN 'ANOMALY' END                                       AS flag
# MAGIC FROM scored
# MAGIC WHERE avg_prev_28d IS NOT NULL
# MAGIC ORDER BY usage_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Root cause: which job or warehouse spent the most *above its own normal* on a single day?
# MAGIC WITH by_source AS (
# MAGIC     SELECT 
# MAGIC         usage_date,
# MAGIC         COALESCE(usage_metadata.job_id, usage_metadata.warehouse_id) AS source,
# MAGIC         SUM(cost_usd)                                                AS cost_usd
# MAGIC     FROM workspace.finops_demo.v_usage_cost
# MAGIC     GROUP BY ALL
# MAGIC ), scored AS (
# MAGIC     SELECT *,
# MAGIC             AVG(cost_usd) OVER (PARTITION BY source ORDER BY usage_date ROWS BETWEEN 28 PRECEDING AND 1 PRECEDING) AS usual_cost
# MAGIC     FROM by_source
# MAGIC )
# MAGIC SELECT 
# MAGIC     usage_date,
# MAGIC     source,
# MAGIC     ROUND(cost_usd, 0)              AS cost_usd,
# MAGIC     ROUND(usual_cost, 0)            AS usual_cost,
# MAGIC     ROUND(cost_usd - usual_cost, 0) AS extra_cost_usd
# MAGIC FROM scored
# MAGIC WHERE usual_cost IS NOT NULL
# MAGIC ORDER BY extra_cost_usd DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Leak 5: a scheduled job on interactive (all-purpose) compute
# MAGIC Scheduled jobs belong on jobs compute, which has a much lower DBU price. The estimate below re-prices the same DBUs at the jobs-compute SKU. It is an approximation: DBU consumption can differ slightly between compute types.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     u.usage_metadata.job_id                                                    AS job_id,
# MAGIC     u.sku_name,
# MAGIC     ROUND(SUM(u.cost_usd), 0)                                                  AS actual_cost_usd,
# MAGIC     ROUND(SUM(u.usage_quantity * jp.pricing.effective_list.default), 0)        AS est_cost_on_jobs_compute_usd,
# MAGIC     ROUND(SUM(u.cost_usd) - SUM(u.usage_quantity * jp.pricing.effective_list.default), 0) AS est_savings_usd
# MAGIC FROM workspace.finops_demo.v_usage_cost u
# MAGIC JOIN workspace.finops_demo.v_list_prices jp ON  jp.sku_name = replace(u.sku_name, 'ALL_PURPOSE', 'JOBS') AND jp.cloud = u.cloud AND jp.currency_code = 'USD' AND jp.price_end_time IS NULL
# MAGIC WHERE u.usage_metadata.job_id IS NOT NULL AND u.sku_name LIKE '%ALL_PURPOSE%'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY est_savings_usd DESC;