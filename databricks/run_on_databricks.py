# Databricks notebook source
# MAGIC %md
# MAGIC # Dhaka air quality: silver and gold on Databricks
# MAGIC The Spark jobs take a SparkSession and a lake path, so the same code runs here unchanged.
# MAGIC 1. Upload the bronze Delta folders (air_quality, weather, worldbank) to a Unity Catalog volume or DBFS.
# MAGIC 2. Add the repo `src` folder to the workspace and set the two values in the next cell.

# COMMAND ----------
import os
import sys

LAKE_ROOT = "dbfs:/FileStore/dhaka_aq/lake"          # where you uploaded the bronze folders
SRC_PATH = "/Workspace/Users/<your_user>/dhaka_air_quality_lakehouse/src"  # edit this

os.environ["LAKE_URI"] = LAKE_ROOT
sys.path.insert(0, SRC_PATH)

# COMMAND ----------
from dhaka_aq.spark_jobs import bronze_to_silver, silver_to_gold

bronze_to_silver.run(spark)
silver_to_gold.run(spark)

# COMMAND ----------
display(spark.read.format("delta").load(f"{LAKE_ROOT}/gold/agg_daily_station").orderBy("local_date", ascending=False).limit(20))
