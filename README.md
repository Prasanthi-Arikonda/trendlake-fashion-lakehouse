# TrendLake: Fashion Retail Demand & Restock Lakehouse

**A PySpark lakehouse on Databricks that turns 31.8 million H&M transactions into weekly answers to three business questions: _What's trending? What's slowing? What should we restock?_**

`PySpark` · `Spark SQL` · `Databricks (Free Edition)` · `Delta Lake` · `Unity Catalog` · `Liquid Clustering` · `pandas` · `Databricks AI/BI Dashboards` · `Git`

![TrendLake dashboard](docs/images/dashboard.png)

---

## The business problem

Fashion demand changes fast and is highly seasonal. Retailers lose money in two ways:

- **Overstock:** buying too much of what is slowing down leads to markdowns and waste.
- **Understock:** not buying enough of what is taking off leads to empty shelves and lost sales.

The signals are in the sales data, but at **31.8 million rows** the raw transactions are too large and messy to read directly. TrendLake builds a reliable pipeline that cleans the data, models it into weekly business tables, forecasts demand and surfaces clear restock priorities.

## Key results

| Area | Result |
|---|---|
| **Scale** | 31.8M transactions, 1.37M customers, 105K products processed through bronze, silver and gold layers |
| **CSV → Delta** | Analytical query **9.5× faster** (5.61 s → 0.59 s, median of repeated runs) |
| **Liquid clustering** | Files containing a one-month date range reduced from **36 to 2** (94% fewer files to scan) |
| **Gold tables** | Dashboard query **2.8× faster** than computing from silver (1.28 s → 0.46 s), identical results |
| **Forecast** | Seasonal baseline achieved **19.2% WAPE** on an 8-week back-test, vs 39.5% for a moving average |
| **Data quality** | Automated checks: row counts, leading-zero preservation, business rules, referential integrity (all PASS) |

## Architecture

```mermaid
flowchart LR
    A["Kaggle CSVs<br/>(3 files, 3.7 GB)"] --> B["Unity Catalog Volume<br/>bronze.raw_files"]
    B --> C["BRONZE<br/>raw Delta tables<br/>+ audit columns"]
    C --> D["SILVER<br/>typed, cleaned,<br/>quantity column,<br/>week and season"]
    D --> E["GOLD<br/>weekly_sales<br/>product_type_trends"]
    E --> F["FORECAST<br/>demand_forecast<br/>(back-tested)"]
    E --> G["RESTOCK<br/>restock_priority"]
    F --> G
    E --> H["AI/BI Dashboard"]
    G --> H
```

All tables live in a Unity Catalog `trendlake` catalog with one schema per layer: `trendlake.bronze`, `trendlake.silver`, `trendlake.gold`.

## Pipeline

| Step | File | What it does |
|---|---|---|
| 0 | [`sql/00_setup_catalog_schemas.sql`](sql/00_setup_catalog_schemas.sql) | Creates the bronze/silver/gold schemas and the landing volume (idempotent) |
| 1 | [`notebooks/01_bronze_ingestion.py`](notebooks/01_bronze_ingestion.py) | Loads raw CSVs into Delta tables as text, adds `_source_file` and `_ingested_at`, verifies row counts |
| 2 | [`notebooks/02_silver_transformation.py`](notebooks/02_silver_transformation.py) | Casts types, converts duplicate rows into a `quantity` column, adds week/month/season, runs business-rule checks |
| 3 | [`notebooks/03_gold_modeling.py`](notebooks/03_gold_modeling.py) | Builds weekly sales (complete weeks only) and labels product types as Trending / Steady / Slowing |
| 4 | [`notebooks/04_performance_benchmarks.py`](notebooks/04_performance_benchmarks.py) | Measures CSV vs Delta, unclustered vs liquid-clustered, and silver vs gold |
| 5 | [`notebooks/05_demand_forecast.py`](notebooks/05_demand_forecast.py) | Back-tests three forecasting methods and forecasts the next 4 weeks with the winner |
| 6 | [`notebooks/06_restock_signals.py`](notebooks/06_restock_signals.py) | Combines forecast and trend labels into a restock priority list with confidence flags |
| 7 | [`dashboards/`](dashboards/) | Databricks AI/BI dashboard definition (layout and SQL only, no data) |

## Key design decisions

**1. Product IDs kept as text in bronze.**
`article_id` values have leading zeros (`0108775015`). Letting Spark infer types would turn them into numbers and drop the zero, silently breaking joins. Bronze stores everything as text; types are cast in silver. A check confirms all IDs are still 10 characters.

**2. Duplicate rows converted to a quantity column, not deleted.**
2,974,905 rows (9.4%) were exact duplicates. The dataset has no quantity column, and the Kaggle documentation states that duplicate rows represent multiple purchases of the same item. Duplicates were collapsed into `quantity`: 31.8M rows became 28.8M, and total units still equal 31,788,324, so no sales were lost.

**3. Partial weeks removed.**
The data starts on a Thursday and ends on a Tuesday, so the first and last weeks contain only 4 and 2 days. Left in, the final week would look like a sales collapse exactly where trend analysis and forecasting look. Only the 104 complete weeks are used in gold.

**4. Trends measured year-over-year.**
Fashion is seasonal, so comparing September with August only shows the season changing. A product type is **Trending** if its last 4 weeks are ≥ 20% above the same 4 weeks last year (with non-negative momentum), and **Slowing** if ≤ −20%. The threshold sits well above the overall YoY change of +8.7%. Product types under 2,000 units in 4 weeks are labeled **Low volume**; together they are only 2.6% of sales.

**5. Uncategorized products excluded from rankings.**
The placeholder product type `Unknown` rose over 1,000% year-over-year, most likely because more items were left uncategorized rather than because of demand. It is labeled `Unclassified` and kept in the data but excluded from trend rankings.

**6. Liquid clustering instead of partitioning.**
Partitioning a 1 GB table by date would create hundreds of small partitions (the small-files problem). Liquid clustering on `sale_date` organizes data by date inside a small number of files.

## Data quality

![Bronze checks](docs/images/bronze_checks.png)

| Layer | Checks |
|---|---|
| Bronze | Row counts match the source exactly; no `article_id` lost its leading zeros |
| Silver | No missing dates; all prices > 0; all quantities ≥ 1; every sold product exists in the catalog and every buyer exists in customers (left anti joins); total units reconcile with bronze |
| Gold | Total units reconcile with silver minus the two partial weeks (31,557,521) |

## Performance benchmarks

Method: same data and same query on both sides, one warm-up run excluded, median of repeated timed runs. For silver vs gold, both queries were verified to return identical results (10,799 rows, 31,557,521 units).

![Benchmark results](docs/images/benchmark_results.png)

| Experiment | Before | After | Result |
|---|---|---|---|
| Raw CSV vs Delta (bronze) | 5.61 s | 0.59 s | **9.5× faster** |
| Unclustered vs liquid-clustered (one-month filter) | 36 of 36 files contain the date range | 2 of 16 files | **94% fewer files to scan** |
| Silver (28.8M rows + join) vs Gold (207K rows) | 1.28 s | 0.46 s | **2.8× faster** |

**An honest note on clustering:** wall-clock time improved only about 6% (0.617 s → 0.582 s), within run-to-run variation. At 1 GB, each serverless query has roughly 0.5 s of fixed overhead, so skipping data barely shows in total time. The file pruning is the part that scales: on a much larger table, reading 2 files instead of 36 would be a substantial saving.

## Demand forecast

Weekly demand for the top 10 product types was forecast with three simple, explainable methods. Each was back-tested on 8 hidden weeks (27 Jul – 14 Sep 2020) using only earlier data, and scored with **WAPE** (total absolute error ÷ total actual units).

![Forecast comparison](docs/images/forecast_comparison.png)

| Method | Rule | WAPE |
|---|---|---|
| **Seasonal naive (winner)** | Same week last year | **19.2%** |
| Growth-adjusted seasonal | Same week last year × recent growth ratio | 26.2% |
| Moving average | Average of the last 4 weeks | 39.5% |

The moving average failed because it ignores seasonality (for example, 108% error on bikini tops at the end of summer). The growth-adjusted method did worse than the plain seasonal method because its growth ratio was measured during the unusual 2020 store-reopening period and did not carry forward. The winning method was selected from the back-test and not tuned further against the same test weeks, to avoid overfitting.

## Restock signals

The dataset contains **no inventory data**, so TrendLake does not suggest order quantities. It ranks where demand is heading:

- **High:** forecast for the next 4 weeks is ≥ 20% above the last 4 weeks, or the product type is Trending
- **Low:** forecast ≥ 20% below, or Slowing
- **Medium:** everything else
- **Low confidence flag:** back-test error above 30%

Example output: **Sweater** is High priority with an expected +81% autumn increase, flagged low confidence (44% back-test error). **Dress** (+24%) and **Blouse** (+29%) are High with reliable forecasts. **Bikini top** is Low (−22%, end of summer).

## Repository structure

```
trendlake-fashion-lakehouse/
├── sql/00_setup_catalog_schemas.sql
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   ├── 03_gold_modeling.py
│   ├── 04_performance_benchmarks.py
│   ├── 05_demand_forecast.py
│   └── 06_restock_signals.py
├── dashboards/          # AI/BI dashboard definition (.lvdash.json)
├── docs/images/         # screenshots used in this README
└── .gitignore           # blocks all data files and secrets
```

## How to reproduce

1. Create a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account.
2. Accept the rules of the [H&M Personalized Fashion Recommendations](https://www.kaggle.com/c/h-and-m-personalized-fashion-recommendations) competition on Kaggle and download `articles.csv`, `customers.csv` and `transactions_train.csv` (the images folder is not needed).
3. In Databricks, create a catalog named `trendlake` and run `sql/00_setup_catalog_schemas.sql`.
4. Upload the three CSVs to the volume `/Volumes/trendlake/bronze/raw_files/`.
5. Clone this repository as a Databricks Git folder and run notebooks `01` to `06` in order on serverless compute.
6. Open the dashboard in `dashboards/`.

## Data and terms of use

Data comes from the Kaggle competition *H&M Personalized Fashion Recommendations*, provided by H&M Group. Under the competition rules, the data may be used for non-commercial purposes, including academic research and education, and may not be redistributed. **No data files are included in this repository**: `.gitignore` blocks all data formats, notebooks are committed in source format (code only, no outputs), and screenshots show aggregated results only. Customer identifiers in the source data are anonymized by H&M.

Prices in the source data are scaled, so this project reports units and a relative sales value index rather than currency amounts.

## Limitations and next steps

- **No inventory data:** restock priority is demand-based only. With stock levels, it could estimate weeks of cover and suggested order quantities.
- **2020 pandemic effects:** 2020 sales patterns were unusual, which affects year-over-year comparisons and forecasting.
- **Forecast scope:** only the top 10 product types are forecast. Several fast-growing mid-sized categories (Cardigan, Hoodie, Jacket, Blazer) fall outside it; extending the forecast would catch them.
- **Model complexity:** with two years of weekly data, simple seasonal methods are a strong baseline. A machine learning model would need to beat them in the same back-test to be worth adding.
- **Orchestration:** the notebooks run manually in order; a Databricks Job could run the full pipeline on a schedule.

## Author

**Prasanthi Arikonda** · M.S. Business Analytics & AI, The University of Texas at Dallas · [GitHub](https://github.com/Prasanthi-Arikonda)
