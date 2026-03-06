"""
Silver Validation with DQX — Configuration-Driven

Reads the bronze table, applies domain-specific DQX quality checks loaded from
a YAML file, and writes valid rows to silver and invalid rows to a quarantine table.
The DQX checks file path is set per-domain in the pipeline configuration.
"""

import yaml
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, col, to_date, to_timestamp
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

domain = spark.conf.get("domain")
bronze_schema = spark.conf.get("bronze_schema")
silver_schema = spark.conf.get("silver_schema")
quarantine_schema = spark.conf.get("quarantine_schema")
dqx_checks_path = spark.conf.get("dqx_checks_path")

bronze_table = f"{bronze_schema}.bronze_{domain}"
silver_table = f"silver_{domain}"
quarantine_table = f"{quarantine_schema}.quarantine_{domain}"

ws = WorkspaceClient()
dq_engine = DQEngine(ws)

checks = dq_engine.load_checks_from_workspace(dqx_checks_path)


# Intermediate view: apply DQX checks and add _warning / _error columns
@dp.temporary_view()
def dq_checked():
    df = spark.readStream.table(bronze_table)
    return dq_engine.apply_checks_by_metadata(df, checks)


@dp.table(
    name=silver_table,
    comment=f"Validated {domain} data — rows passing all DQX quality checks",
)
def silver_valid():
    df = spark.readStream.table("dq_checked")
    return (
        dq_engine.get_valid(df)
        .withColumn("_validated_at", current_timestamp())
    )


@dp.table(
    name=quarantine_table,
    comment=f"Quarantined {domain} rows — DQX errors and warnings attached",
)
def silver_quarantine():
    df = spark.readStream.table("dq_checked")
    return (
        dq_engine.get_invalid(df)
        .withColumn("_quarantined_at", current_timestamp())
    )
