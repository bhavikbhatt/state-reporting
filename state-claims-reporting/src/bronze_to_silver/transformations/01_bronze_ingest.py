"""
Bronze Ingestion — Configuration-Driven

This single file is reused by all domain pipelines (member, claims, provider, pharmacy).
The pipeline's `configuration` block sets domain-specific values that drive table names,
source paths, schema hints, and file formats. No domain-specific if/else logic is needed.
"""

from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, col, input_file_name, lit

domain = spark.conf.get("domain")
landing_path = spark.conf.get("landing_path")
landing_format = spark.conf.get("landing_format", "csv")
schema_hints = spark.conf.get("landing_schema_hints", "")
schema_location_base = spark.conf.get("schema_location_base")
bronze_schema = spark.conf.get("bronze_schema")

bronze_table = f"{bronze_schema}.bronze_{domain}"


@dp.table(
    name=bronze_table,
    comment=f"Raw {domain} data ingested from landing zone via Auto Loader",
)
def bronze_ingest():
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", landing_format)
        .option("cloudFiles.schemaLocation", f"{schema_location_base}/bronze_{domain}")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("rescuedDataColumn", "_rescued_data")
    )

    if landing_format == "csv":
        reader = reader.option("header", "true").option("multiLine", "true")

    if schema_hints:
        reader = reader.option("cloudFiles.schemaHints", schema_hints)

    return (
        reader.load(landing_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", input_file_name())
        .withColumn("_domain", lit(domain))
    )
