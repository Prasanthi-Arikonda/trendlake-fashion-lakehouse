# Databricks notebook source
# Cell 1: Project settings + a first look at the raw CSV files

CATALOG = "trendlake"
RAW_PATH = f"/Volumes/{CATALOG}/bronze/raw_files"

SOURCE_FILES = {
    "articles": f"{RAW_PATH}/articles.csv",
    "customers": f"{RAW_PATH}/customers.csv",
    "transactions": f"{RAW_PATH}/transactions_train.csv",
}

for name, path in SOURCE_FILES.items():
    print(f"===== {name} =====")
    first_lines = spark.read.text(path).limit(3).collect()
    for row in first_lines:
        print(row.value)
    print()

# COMMAND ----------

# Cell 2: Reusable function to load one raw CSV file into a bronze Delta table
from pyspark.sql import functions as F

def load_csv_to_bronze(name, path, multiline=False):
    table_name = f"{CATALOG}.bronze.{name}"

    df = (
        spark.read
        .option("header", True)          # first line = column names
        .option("inferSchema", False)    # keep everything as text (protects leading zeros)
        .option("multiLine", multiline)  # only needed for files with line breaks inside text
        .option("quote", '"')
        .option("escape", '"')
        .csv(path)
        .withColumn("_source_file", F.col("_metadata.file_path"))  # which file each row came from
        .withColumn("_ingested_at", F.current_timestamp())         # when it was loaded
    )

    (df.write
       .mode("overwrite")
       .option("overwriteSchema", True)
       .saveAsTable(table_name))

    row_count = spark.table(table_name).count()
    print(f"Loaded {table_name}: {row_count:,} rows")
    return row_count


# Test the function on the smallest file first
load_csv_to_bronze("articles", SOURCE_FILES["articles"], multiline=True)

# COMMAND ----------

# Cell 3: Load the remaining two files into bronze using the same function
# multiLine stays False here: these files have no line breaks inside text,
# and keeping it off lets Spark split the big file and read the pieces in parallel (much faster)

customers_count = load_csv_to_bronze("customers", SOURCE_FILES["customers"])
transactions_count = load_csv_to_bronze("transactions", SOURCE_FILES["transactions"])

# COMMAND ----------

# Cell 4: Automated bronze checks: row counts + leading zeros preserved

EXPECTED_ROWS = {
    "articles": 105_542,
    "customers": 1_371_980,
    "transactions": 31_788_324,
}

results = []
for name, expected in EXPECTED_ROWS.items():
    actual = spark.table(f"{CATALOG}.bronze.{name}").count()
    status = "PASS" if actual == expected else "FAIL"
    results.append((name, expected, actual, status))

display(spark.createDataFrame(results, ["table", "expected_rows", "actual_rows", "status"]))

# article_id should always be exactly 10 characters (e.g. 0108775015).
# If leading zeros were lost, some IDs would be shorter.
for name in ["articles", "transactions"]:
    bad = (spark.table(f"{CATALOG}.bronze.{name}")
                .filter(F.length("article_id") != 10)
                .count())
    print(f"{name}: article_id values NOT 10 characters long = {bad}")