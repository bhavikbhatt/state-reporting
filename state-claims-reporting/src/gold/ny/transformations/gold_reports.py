"""
Gold Reporting — New York

NY-specific encounter and member summary reporting tables.
Reads from shared silver tables and applies NY business rules,
timely filing filters, and DQX quality checks before final output.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

state_code = spark.conf.get("state_code")
state_name = spark.conf.get("state_name")
silver_schema = spark.conf.get("silver_schema")
dqx_checks_path = spark.conf.get("dqx_checks_path")
timely_filing_days = int(spark.conf.get("ny_timely_filing_days", "90"))

ws = WorkspaceClient()
dq_engine = DQEngine(ws)
gold_checks = dq_engine.load_checks_from_workspace(dqx_checks_path)


@dp.materialized_view(
    name=f"gold_encounter_report_{state_code.lower()}",
    comment=f"Encounter-level reporting for {state_name} — filtered and enriched for state submission",
)
def encounter_report():
    claims = spark.read.table(f"{silver_schema}.silver_claims")
    members = spark.read.table(f"{silver_schema}.silver_member")
    providers = spark.read.table(f"{silver_schema}.silver_provider")

    encounters = (
        claims
        .filter(F.col("state_code") == state_code)
        .filter(F.col("claim_status") == "Paid")
        .filter(
            F.datediff(F.col("paid_date"), F.col("service_date")) <= timely_filing_days
        )
        .join(
            members.select("member_id", "medicaid_id", "date_of_birth", "gender", "race", "ethnicity"),
            on="member_id",
            how="inner",
        )
        .join(
            providers.select("npi", "specialty", "taxonomy_code", "provider_type"),
            on=F.col("provider_npi") == F.col("npi"),
            how="left",
        )
        .select(
            "claim_id",
            "member_id",
            "medicaid_id",
            "provider_npi",
            "service_date",
            "paid_date",
            "claim_type",
            "procedure_code",
            F.col("diagnosis_code_1").alias("primary_diagnosis_code"),
            "diagnosis_code_2",
            "diagnosis_code_3",
            "billed_amount",
            "allowed_amount",
            "paid_amount",
            "state_code",
            "date_of_birth",
            "gender",
            "race",
            "ethnicity",
            "specialty",
            "taxonomy_code",
        )
        .withColumn("reporting_period", F.date_trunc("month", F.col("service_date")))
    )

    checked = dq_engine.apply_checks_by_metadata(encounters, gold_checks)
    return dq_engine.get_valid(checked)


@dp.materialized_view(
    name=f"gold_member_summary_{state_code.lower()}",
    comment=f"Member-level summary for {state_name} — enrollment and utilization metrics",
)
def member_summary():
    claims = spark.read.table(f"{silver_schema}.silver_claims")
    members = spark.read.table(f"{silver_schema}.silver_member")

    member_claims = (
        claims
        .filter(F.col("state_code") == state_code)
        .filter(F.col("claim_status") == "Paid")
        .groupBy("member_id")
        .agg(
            F.count("claim_id").alias("total_claims"),
            F.sum(F.col("paid_amount").cast("decimal(12,2)")).alias("total_paid"),
            F.min("service_date").alias("first_service_date"),
            F.max("service_date").alias("last_service_date"),
            F.countDistinct("provider_npi").alias("distinct_providers"),
            F.countDistinct("procedure_code").alias("distinct_procedures"),
        )
    )

    return (
        members
        .filter(F.col("state") == state_code)
        .join(member_claims, on="member_id", how="left")
        .select(
            "member_id",
            "medicaid_id",
            "date_of_birth",
            "gender",
            "race",
            "ethnicity",
            "zip_code",
            "county",
            "eligibility_status",
            "enrollment_start_date",
            "enrollment_end_date",
            "pcp_npi",
            "total_claims",
            "total_paid",
            "first_service_date",
            "last_service_date",
            "distinct_providers",
            "distinct_procedures",
        )
        .withColumn("state_code", F.lit(state_code))
    )
