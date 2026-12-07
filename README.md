# Databricks FinOps Detective

**Five cost leaks are hidden in a Databricks workspace. Can you find them with SQL?**

This repo is a hands-on FinOps exercise built on Databricks system tables. It generates six months of **synthetic** cost data for a fictional company, *Acme Analytics*. Five common cost leaks are planted in the data, and a second notebook detects each one with plain SQL.

The detection queries work on the **real** system tables too. Change one dropdown and they run against your own workspace.

📖 Read the full walkthrough on Medium: [I Planted 5 Cost Leaks in a Databricks Workspace. Here's How to Find Them with SQL](https://medium.com/@YOUR-USERNAME/ARTICLE-LINK)

![Dashboard](images/1_overview.png)

---

## The five leaks

| # | Leak | Detected with |
|---|---|---|
| 1 | A job that runs far more often than its data changes | `system.billing.usage` |
| 2 | Spend that no team owns (missing tags) | `system.billing.usage` |
| 3 | Queries that read terabytes to return a few rows | `system.query.history` |
| 4 | A cost spike nobody noticed | `system.billing.usage` |
| 5 | A scheduled job on the wrong compute type | `system.billing.usage` + `system.billing.list_prices` |

Want to solve them yourself first? Run notebook 01, then try to write your own queries before opening notebook 02.

---

## Quick start (about 5 minutes)

Everything runs on [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition), so no paid account is needed.

1. Sign up for Databricks Free Edition.
2. Download the two notebooks from this repo.
3. In Databricks, go to **Workspace → Import → File** and import both.
4. Run **`01_generate_synthetic_data`** (takes about a minute).
5. Run **`02_detect_cost_leaks`** and go through the leaks one by one.

By default the tables are written to `workspace.finops_demo`. You can change the catalog and schema with the widgets at the top of each notebook. If you do, use the same values in both notebooks and update the table names in the SQL cells of notebook 02.

---

## Repo structure

```
finops/
├── README.md
├── 01_generate_synthetic_data.py   # builds the synthetic tables with the planted leaks
├── 02_detect_cost_leaks.py         # one detection query per leak + dashboard instructions
└── images/                         # screenshots used in the README and the article
```

---

## What the notebooks create

**Notebook 01** writes three tables that mirror a subset of the columns of the real system tables:

| Synthetic table | Mirrors | Rows |
|---|---|---|
| `billing_usage` | `system.billing.usage` | ~60,600 |
| `query_history` | `system.query.history` | ~25,600 |
| `list_prices` | `system.billing.list_prices` | 3 |

The data covers **May–October 2026** for a company with four teams, eight scheduled jobs, three serverless SQL warehouses and eight SQL users. It uses a fixed random seed (`SEED = 42`), so every run produces exactly the same numbers.

**Notebook 02** creates three views (`v_usage_cost`, `v_list_prices`, `v_query_history`) and runs every query against them. That indirection is what makes the queries portable.

---

## Run it on your real workspace

1. Open `02_detect_cost_leaks`.
2. Set the **source** widget to `system`.
3. Run the setup cell. The views now point to `system.billing.*` and `system.query.history`.
4. Run the rest of the notebook.

Things to know:

- **Permissions:** you need `USE` and `SELECT` on the `system` catalog schemas, granted by an account admin. On Free Edition you are the admin already.
- **Job names:** billing data only contains job IDs. Join `system.lakeflow.jobs` on `job_id` to get names.
- **Thresholds:** "24+ runs per day" and "z-score above 3" are starting points. Tune them to your workspace.
- **Free Edition:** the queries run, but with a single user and light usage there won't be much to find.

---

## Simplifications

This is a teaching dataset, not a cost benchmark.

- **Prices per DBU are illustrative**, not official Databricks list prices.
- Only a **subset of columns** of each system table is generated.
- Job usage is **one billing record per run**. The real table splits usage into hourly records.
- Warehouse cost is modelled as **busy time + 10 minutes of auto-stop idle per active hour**, capped at one hour.
- A larger warehouse does **not** make queries faster in the simulation. In reality it would partly, but the conclusion holds: a full table scan is still a full table scan.

---

## Disclaimer

All data in this repo is synthetic. Acme Analytics, its users and its workloads are fictional. Any resemblance to a real workspace is a sign that you should run notebook 02 on yours.

---

## License

MIT. Use it, adapt it and share it.

If you find a leak in your own workspace with this, I'd love to hear about it. Open an issue or reach out on [LinkedIn](https://www.linkedin.com/in/sofia-prosiliakou/).
