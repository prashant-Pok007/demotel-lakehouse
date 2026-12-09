from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = spark.conf.get("landing_path")   # from pipeline settings; would be s3://... in production


def autoload(folder, file_format, file_pattern=None):
    """Read new files from a landing folder with Auto Loader. All columns arrive as text."""
    reader = (spark.readStream
              .format("cloudFiles")                      # cloudFiles = Auto Loader
              .option("cloudFiles.format", file_format))
    if file_format == "csv":
        reader = reader.option("header", "true")
    if file_pattern:
        reader = reader.option("pathGlobFilter", file_pattern)
    return (reader.load(f"{LANDING}/{folder}/")
            .withColumn("_source_file", F.col("_metadata.file_path"))   # which file each row came from
            .withColumn("_ingested_at", F.current_timestamp()))         # when we loaded it


@dp.table(name="bronze.cdr", comment="Call detail records from hourly JSON files, loaded as-is")
def bronze_cdr():
    return autoload("network_cdr", "json")


@dp.table(name="bronze.customers", comment="CRM customer files (full extract and daily changes), as-is")
def bronze_customers():
    return autoload("crm", "csv")


@dp.table(name="bronze.tickets", comment="Support tickets from daily CSV files, as-is")
def bronze_tickets():
    return autoload("support", "csv")


@dp.table(name="bronze.towers", comment="Tower reference data, as-is")
def bronze_towers():
    return autoload("towers", "csv")


@dp.table(name="bronze.plans", comment="Plan catalogue from billing, as-is")
def bronze_plans():
    return autoload("billing", "csv", "plans*.csv")


@dp.table(name="bronze.invoices", comment="Monthly invoices from billing, as-is")
def bronze_invoices():
    return autoload("billing", "csv", "invoices_*.csv")



