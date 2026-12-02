# Najd National Bank: 30-Day Re-Delinquency Analytics on Azure Databricks

An end-to-end data engineering project for a fictional Saudi retail bank. It ingests core-banking extracts, builds a Kimball star schema in a medallion lakehouse (bronze → silver → gold), flags customers who fall behind again within 30 days of curing a missed installment, and serves the results through Genie, an AI/BI dashboard and Databricks One. Deployment is automated with Databricks Asset Bundles and GitHub Actions.

All data in this repo is synthetic.

## Business problem

Customers who become current again after a missed installment often miss again within 30 days ("30-day re-delinquency"). This raises expected credit losses and provisions, strains collections teams, and draws regulatory attention from SAMA.

Goals:

1. Identify 30-day re-delinquencies: a missed installment whose due date falls 0–30 days after the same customer cured the previous delinquency on the same product.
2. Highlight the products and customer segments that drive most of them.
3. Compare performance across branches, relationship managers and regions.

## Architecture

<img width="778" height="584" alt="image" src="https://github.com/user-attachments/assets/308d14ee-2ac8-42a9-96cb-8a1d9fb7cd34" />


- **Storage:** ADLS Gen2 with containers `metastore-root`, `data`, `catalog-location`
- **Governance:** Unity Catalog, catalog `banking`, schemas `bronze`, `silver`, `gold`
- **Compute:** serverless (notebooks and jobs), serverless SQL warehouse
- **Orchestration:** Lakeflow Job `banking_end_to_end_job`
- **CI/CD:** Databricks Asset Bundle `banking-end-to-end-project` + GitHub Actions

## Data model

Grain: one row per installment delinquency event.

| Layer | Table | Description |
| --- | --- | --- |
| Bronze | `cbs_customer`, `cbs_branch`, `cbs_product`, `cbs_repayment` | Raw core-banking feeds (`cbs` = Core Banking System), append only |
| Silver | `dim_customer` | Customers, National ID / Iqama and names masked (PDPL) |
| Silver | `dim_branch` | Branches with city and Saudi administrative region |
| Silver | `dim_product` | Products with Shariah structure (Murabaha / Tawarruq / Ijara) |
| Silver | `fact_repayment` | Wide fact: delinquency events joined to all dimensions |
| Gold | `fact_redelinquency_event` | Each event with its 30-day re-delinquency flag |
| Gold | `agg_redelinquency_branch_product` | KPIs by branch × product: events, re-delinquencies, rate (%), total and average SAR |

Naming: lowercase snake_case, singular entities, three-part names `banking.<layer>.<table>`. Column suffixes: `_id` / `_code` keys, `_date` dates, `_sar` amounts, `_flag` 0/1 indicators.

## Repository structure

```text
azure-databricks-najd-bank-redelinquency/
├── bronze/
│   ├── customers_raw_data_ingestion.py
│   ├── branches_raw_data_ingestion.py
│   ├── products_raw_data_ingestion.py
│   └── repayments_raw_data_ingestion.py
├── silver/
│   ├── dim_customer_ingestion.py
│   ├── dim_branch_ingestion.py
│   ├── dim_product_ingestion.py
│   └── fact_repayment_ingestion.py
├── gold/
│   └── redelinquency_analysis.py
├── raw_data/
│   ├── customer_raw.csv        
│   ├── branch_raw.csv          
│   ├── branch_raw_2.csv        
│   ├── product_raw.csv         
│   ├── product_raw_2.csv       
│   └── repayment_raw.csv       
├── resources/
│   └── job.yml                 # Lakeflow Job (relative notebook paths)
├── databricks.yml              # Asset Bundle: dev and prod targets
└── .github/workflows/
    ├── deploy-dev.yml          # on push to dev
    └── deploy-prod.yml         # on push to main
```

## Pipeline logic

**Bronze:** Auto Loader (`cloudFiles`, CSV, header, inferred types with schema hints, one file per trigger, `availableNow`) appends each staging feed to its bronze table.

**Silver:** each notebook reads bronze with `spark.readStream.table`, then uses `foreachBatch` to deduplicate on the business key, apply a `transform` function (typing, cleaning, PII masking, `load_timestamp`) and `MERGE` into the target: update when matched, insert when not. The target is created empty once with `mode("ignore")`, so a rerun can never overwrite it. The fact notebook joins all three dimensions into one wide table and merges on `event_id`.

**Gold:** a batch read of the silver fact, then:

```python
w = Window.partitionBy("customer_id", "product_code").orderBy("due_date")
prev_cure_date       = lag("cure_date").over(w)
days_since_last_cure = datediff("due_date", prev_cure_date)
redelinquency_30d_flag = 1 if 0 <= days_since_last_cure <= 30 else 0
```

The result is aggregated by branch × product into the KPI table.

## Prerequisites

- An Azure subscription (pay-as-you-go or free account) and an Azure Databricks **Premium** workspace
- ADLS Gen2 storage account (hierarchical namespace on), Access Connector for Azure Databricks with **Storage Blob Data Contributor** on the storage account
- Unity Catalog metastore assigned to the workspace, with a storage credential and external locations for the `data` and `catalog-location` containers
- Databricks CLI (`databricks -v`) and a personal access token
- A GitHub repository with `main` and `dev` branches

**Data residency:** choose an Azure region that meets your organization's SAMA / NDMO requirements, and check current Azure region availability for Saudi Arabia rather than assuming it.

## Setup

1. Create the catalog and schemas:

   ```sql
   CREATE CATALOG IF NOT EXISTS banking
     MANAGED LOCATION 'abfss://catalog-location@<storage-account>.dfs.core.windows.net/';
   CREATE SCHEMA IF NOT EXISTS banking.bronze;
   CREATE SCHEMA IF NOT EXISTS banking.silver;
   CREATE SCHEMA IF NOT EXISTS banking.gold;
   ```

2. Upload the first delivery to staging (`data` container):

   | File | Folder |
   | --- | --- |
   | `customer_raw.csv` | `staging/customers/` |
   | `branch_raw.csv` | `staging/branches/` |
   | `product_raw.csv` | `staging/products/` |
   | `repayment_raw.csv` | `staging/repayments/` |

3. In every notebook, set `base = "abfss://data@<storage-account>.dfs.core.windows.net"`.
4. Run bronze, then the silver dims, then the silver fact, then gold. Or run the job (below).
5. To demo the MERGE, upload `branch_raw_2.csv` and `product_raw_2.csv` to their staging folders and rerun the branch and product bronze and silver notebooks.

## Deploy with Asset Bundles

Replace `<workspace-host>` in `databricks.yml` with your workspace URL (for example `https://adb-1234567890123456.7.azuredatabricks.net`, no trailing slash), then run:

```bash
databricks configure --token          # host + personal access token
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev banking_end_to_end_job
```

Notebook paths in `resources/job.yml` are relative (`../bronze/...`) and must use the same extension as the files in Git (`.py` here).

## CI/CD

| Workflow | Trigger | Action |
| --- | --- | --- |
| `deploy-dev.yml` | push to `dev` | `databricks bundle validate` + `deploy -t dev` |
| `deploy-prod.yml` | push to `main` | `databricks bundle validate` + `deploy -t prod` |

Repository secrets: `DATABRICKS_HOST`, `DATABRICKS_TOKEN`. Flow: `feature/*` → PR → `dev` → PR → `main`. Pushing files under `.github/workflows` needs a GitHub token with the Workflows permission.

## Expected results (sample data)

| Check | Value |
| --- | --- |
| Bronze rows (customer / branch / product / repayment) | 20 / 15 / 15 / 30 |
| `dim_branch` after the 2nd delivery | 16 rows |
| Total events / 30-day re-delinquencies | 30 / 8 (26.67%) |
| Re-delinquent events | EVT0002, 0005, 0006, 0008, 0010, 0015, 0021, 0025 |
| Highest-rate branch | BR004 Jeddah Tahlia, 66.67% (2 of 3) |
| Top product type | Credit Card, 4 of 8 |
| By segment | Retail 4, Affluent 3, Private 1 |

## Business questions (gold)

```sql
-- Highest re-delinquency branch
SELECT branch_name, region,
       ROUND(SUM(total_redelinquencies) * 100.0 / SUM(total_events), 2) AS rate_pct
FROM banking.gold.agg_redelinquency_branch_product
GROUP BY branch_name, region
ORDER BY rate_pct DESC;

-- Month-over-month trend
SELECT due_month, COUNT(*) AS events, SUM(redelinquency_30d_flag) AS redelinquencies
FROM banking.gold.fact_redelinquency_event
GROUP BY due_month
ORDER BY due_month;
```

## Consumption

- **Genie space** on `silver.fact_repayment`, `gold.agg_redelinquency_branch_product` and `gold.fact_redelinquency_event` for plain-English questions
- **AI/BI dashboard:** overall rate counter, rate by branch, re-delinquencies by product type and segment, monthly trend
- Both are shared with the `collections-analysts` group and opened from **Databricks One**

## Compliance notes

- **PDPL / SAMA:** silver keeps only the last 4 digits of the National ID / Iqama and the initials of names; bronze access should be limited to data engineers.
- **Dates:** stored in the Gregorian calendar; an optional Hijri column can be added for display.
- **Amounts:** in Saudi riyals (SAR).

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `Path must be absolute` | Use `abfss://data@<storage-account>.dfs.core.windows.net`, not `blob` and not without `abfss://` |
| A silver dim holds only the newest rows | Drop the table **and** delete its checkpoint folder together, then rerun |
| `cannot configure default credentials` | Replace the `<workspace-host>` placeholder in `databricks.yml`; check `databricks current-user me` |
| `notebook ... not found` in bundle validate | Add the file extension (`.py`) to every `notebook_path` |
| No metastore / `OPERATION_REQUIRES_UNITY_CATALOG` | Create or assign a Unity Catalog metastore to the workspace |
## Changelog

### 2026-12-02: Definition fix and new sample data

**Why.** The first version flagged any missed installment, even one paid a day late, as a delinquency, and divided by every event. Under SAMA staging, an exposure leaves Stage 1 only after more than 30 days past due, so none of the 30 original sample events was a real delinquency. The rate also used a denominator whose outcomes were not yet known.

**What changed**

- **Definitions.** A delinquency is now a missed installment with `days_past_due` > 30. A re-delinquency is the customer's next delinquency on the same product falling due within 30 days of a cure. Only eligible cures count: `cure_date` + 60 days ≤ 31 Oct 2026. Rate = re-delinquencies / eligible cures. This is an internal collections KPI, not a SAMA metric.
- **Data.** `customer_raw.csv` (10,000 customers) and `repayment_raw.csv` (8,194 missed installments, 1,853 delinquencies, 567 open) are regenerated by `raw_data/generate_data.py` (seed 2026). The branch and product files are unchanged.
- **Gold.** `gold/redelinquency_analysis` now:
  - filters to more than 30 DPD,
  - uses `lead()` to find the next delinquency,
  - adds `cured_flag`, `eligible_flag`, `redelinquency_30d_flag` and `cure_month`.

  `fact_redelinquency_event` is now one row per delinquency. `agg_redelinquency_branch_product` stores `total_delinquencies`, `total_cures`, `eligible_cures`, `total_redelinquencies`, `total_amount_sar` and `redelinquency_rate`; roll-ups recompute the rate from these counts.
- **New files.** `gold/business_questions.sql` and `reset_for_new_data` (run once before loading the new data).
- **Genie and dashboard.** Both now compute rates as a sum divided by a sum; the trend uses `cure_month` and eligible cures only.
- **Unchanged.** Table and column names in bronze and silver, the bronze and silver notebooks, the Lakeflow Job and CI/CD.

**New expected results.** 336 of 1,278 eligible cures = 26.29%.

| View | Result |
| --- | --- |
| Product type | Auto Finance 31.1%, Credit Card 28.1%, Personal Finance 25.6%, Home Finance 6.4% |
| Segment | Retail 28.1%, Affluent 20.7%, Private 10.4% |
| Highest branch | BR008 Makkah Al Awali, 40.0% |
| Lowest branch | BR001 Riyadh Olaya, 15.2% |
| Peak cure month | March 2026 (Ramadan), 34.9% |