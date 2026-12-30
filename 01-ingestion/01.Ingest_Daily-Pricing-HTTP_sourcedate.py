# Databricks notebook source
import pandas as pd
from datetime import datetime

# COMMAND ----------

config = {
    "source_base_url": "https://retailpricing.blob.core.windows.net/",
    "source_folder": "daily-pricing",
    "file_prefix": "PW_MW_DR_",
    "date_format": "%d%m%Y",
    "file_extension": "csv",
    "sink_layer": "raw",
    "storage_account": "opuslogistics",
    "sink_folder": "daily-pricing",
    "write_mode": "overwrite",
    "file_format": "csv"
}

# COMMAND ----------

dbutils.widgets.text("prm_processName", "dailypricingSourceingest")

processName = dbutils.widgets.get("prm_processName")

processName = processName.strip()
if not processName:
    raise ValueError("prm_processName is required")


# COMMAND ----------

def get_next_process_date(processName):

    df = spark.sql("""
        SELECT COALESCE(
            DATE_ADD(MAX(PROCESS_FILE_TABLE_DATE), 1),
            DATE '2023-01-01'
        ) AS next_source_file_date
        FROM pricing_analytics.processrunlogs.DELTALAKEHOUSE_PROCRSS_RUNS
        WHERE PROCESS_NAME = :process_name
        AND UPPER(PROCESS_STATUS) = 'COMPLETED'
    """, args={"process_name": processName})

    return df.first()["next_source_file_date"].isoformat()

# COMMAND ----------

def log_process(processName, process_date, processstatus):

    processinsertsql = """
    INSERT INTO pricing_analytics.processrunlogs.DELTALAKEHOUSE_PROCRSS_RUNS
    VALUES (:name, CAST(:date AS DATE), :status)
    """

    spark.sql(processinsertsql, args={
        "name": processName,
        "date": process_date,
        "status": processstatus
    })

    print(f"Audit log inserted: {processstatus}")

# COMMAND ----------

def get_filename(config, process_date):

    date_obj = datetime.strptime(process_date, "%Y-%m-%d")
    formatted_date = date_obj.strftime(config["date_format"])

    return f"{config['file_prefix']}{formatted_date}.{config['file_extension']}"

# COMMAND ----------

def get_source_path(config, process_date):

    base_url = config["source_base_url"].rstrip("/")
    folder = config["source_folder"].strip("/")
    filename = get_filename(config, process_date)

    return f"{base_url}/{folder}/{filename}"

# COMMAND ----------

def read_source(source_url):
    pandas_df = pd.read_csv(source_url)
    return pandas_df

# COMMAND ----------

def convert_to_spark(pandas_df):
    spark_df = spark.createDataFrame(pandas_df)
    return spark_df

# COMMAND ----------

def get_sink_path(config):
    layer = config["sink_layer"]
    account = config["storage_account"]
    folder = config["sink_folder"].strip("/")

    return f"abfss://{layer}@{account}.dfs.core.windows.net/{folder}/"

# COMMAND ----------

def write_sink(spark_df, sink_path, config):
    (
        spark_df.write
        .mode(config["write_mode"])
        .option("header", "true")
        .format(config["file_format"])
        .save(sink_path)
    )

# COMMAND ----------

def run_ingestion(config, process_date):

    source_url = get_source_path(config, process_date)

    sink_path = f"{get_sink_path(config)}process_date={process_date}/"

    print(f"Source: {source_url}")
    print(f"Destination: {sink_path}")

    pandas_df = read_source(source_url)

    spark_df = convert_to_spark(pandas_df)

    write_sink(spark_df, sink_path, config)

    print("Ingestion completed successfully")

    return sink_path

# COMMAND ----------

process_date = get_next_process_date(processName)

print(f"Processing date: {process_date}")

try:
    sink_path = run_ingestion(config, process_date)

except Exception as e:
    log_process(processName, process_date, "Failed")
    print(f"Ingestion failed: {e}")
    raise

else:
    log_process(processName, process_date, "Completed")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM pricing_analytics.processrunlogs.DELTALAKEHOUSE_PROCRSS_RUNS
# MAGIC ORDER BY PROCESS_FILE_TABLE_DATE DESC

# COMMAND ----------

source_url = get_source_path(config, "2023-01-01")

pandas_df = read_source(source_url)

spark_df = convert_to_spark(pandas_df)

spark_df.printSchema()

# COMMAND ----------


