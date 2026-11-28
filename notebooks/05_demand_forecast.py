# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Cell 1: Settings + pick the top 10 product types and load their weekly sales
from pyspark.sql import functions as F
import pandas as pd

CATALOG = "trendlake"
TOP_N = 10            # how many product types to forecast
HOLDOUT_WEEKS = 8     # weeks hidden from the methods, used to test accuracy

weekly = (
    spark.table(f"{CATALOG}.gold.weekly_sales")
    .filter(F.col("product_type_name") != "Unknown")
    .groupBy("product_type_name", "week_start")
    .agg(F.sum("units").alias("units"))
)

latest_week = weekly.agg(F.max("week_start")).first()[0]

top_types = (
    weekly
    .filter(F.col("week_start") > F.date_sub(F.lit(latest_week), 364))   # last 52 weeks
    .groupBy("product_type_name")
    .agg(F.sum("units").alias("units_last_52w"))
    .orderBy(F.desc("units_last_52w"))
    .limit(TOP_N)
)
display(top_types)

top_list = [row["product_type_name"] for row in top_types.collect()]

# Move the small weekly table into pandas for the forecast math
pdf = (
    weekly.filter(F.col("product_type_name").isin(top_list))
    .toPandas()
    .sort_values(["product_type_name", "week_start"])
    .reset_index(drop=True)
)
pdf["week_start"] = pd.to_datetime(pdf["week_start"])

print(f"{len(pdf)} rows = {pdf['product_type_name'].nunique()} product types x {pdf['week_start'].nunique()} weeks")

# COMMAND ----------

# Cell 2: Back-test - forecast the last 8 weeks using only earlier data, then measure error

series = pdf.pivot(index="week_start", columns="product_type_name", values="units")
weeks = list(series.index)
test_weeks = weeks[-HOLDOUT_WEEKS:]            # the 8 hidden weeks
train = series.loc[: weeks[-HOLDOUT_WEEKS - 1]]  # everything the methods may see
LY = pd.Timedelta(weeks=52)                     # "one year earlier" = 52 weeks back

print(f"Methods can see data up to: {train.index[-1].date()}")
print(f"Testing on weeks: {test_weeks[0].date()} to {test_weeks[-1].date()}")

# Inputs each method needs, using ONLY training

# Inputs each method needs, using ONLY training data
last4 = train.tail(4)                                            # last 4 visible weeks
moving_avg = last4.mean()                                        # Method A
growth_ratio = last4.sum() / series.loc[last4.index - LY].sum()  # Method C: recent vs same weeks last year

rows = []
for week in test_weeks:
    for product_type in series.columns:
        same_week_last_year = series.at[week - LY, product_type]
        rows.append({
            "product_type_name": product_type,
            "week_start": week,
            "actual": series.at[week, product_type],
            "A_moving_avg": moving_avg[product_type],
            "B_seasonal_naive": same_week_last_year,
            "C_growth_adjusted": same_week_last_year * growth_ratio[product_type],
        })
backtest = pd.DataFrame(rows)

# WAPE = total absolute error / total actual units, as a %
methods = ["A_moving_avg", "B_seasonal_naive", "C_growth_adjusted"]

def wape(df, method):
    return (df[method] - df["actual"]).abs().sum() / df["actual"].sum() * 100

overall = pd.DataFrame({
    "method": methods,
    "WAPE_pct": [round(wape(backtest, m), 1) for m in methods],
}).sort_values("WAPE_pct")
display(overall)

per_type = backtest.groupby("product_type_name").apply(
    lambda d: pd.Series({m: round(wape(d, m), 1) for m in methods})
).reset_index()
display(per_type)

# COMMAND ----------

# Cell 3: Final forecast with the winning method (B: same week last year)
# Forecasts the next 4 weeks after the data ends, and saves results to gold tables

FORECAST_WEEKS = 4
last_week = series.index[-1]
future_weeks = [last_week + pd.Timedelta(weeks=i) for i in range(1, FORECAST_WEEKS + 1)]

backtest_error = per_type.set_index("product_type_name")["B_seasonal_naive"]

forecast_rows = []
for week in future_weeks:
    for product_type in series.columns:
        forecast_rows.append({
            "product_type_name": product_type,
            "week_start": week.date(),
            "forecast_units": int(round(series.at[week - LY, product_type])),
            "method": "Seasonal naive (same week last year)",
            "backtest_wape_pct": float(backtest_error[product_type]),
        })
forecast = pd.DataFrame(forecast_rows)
display(forecast)

# Save the forecast and the method comparison as Delta tables
(spark.createDataFrame(forecast)
   .write.mode("overwrite").option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.gold.demand_forecast"))

(spark.createDataFrame(overall)
   .write.mode("overwrite").option("overwriteSchema", True)
   .saveAsTable(f"{CATALOG}.gold.forecast_method_comparison"))

print(f"Forecast weeks: {future_weeks[0].date()} to {future_weeks[-1].date()}")
print("Saved: trendlake.gold.demand_forecast and trendlake.gold.forecast_method_comparison")