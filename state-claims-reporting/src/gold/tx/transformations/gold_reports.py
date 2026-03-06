"""
Gold Reporting — Texas

TX-specific HHSC STAR/CHIP encounter and pharmacy reporting.
Reads from shared silver tables and applies TX program filters,
encounter format rules, and DQX quality checks before final output.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

state_code = spark.conf.get("state_code")
state_name = spark.conf.get("state_name")
silver_schema = spark.conf.get("silver_schema")
dqx_checks_path = spark.conf.get("dqx_checks_path")
timely_filing_days = int(spark.conf.get("tx_timely_filing_days", "95"))
hhsc_programs = spark.conf.get("tx_hhsc_program_types", "").split(",")
encounter_formats = spark.conf.get("tx_encounter_format", "837P,837I").split(",")

ws = WorkspaceClient()
dq_engine = DQEngine(ws)
gold_checks = dq_engine.load_checks_from_workspace(dqx_checks_path)


@dp.materialized_view(
    name=f"gold_encounter_report_{state_code.lower()}",
    comment=f"HHSC encounter reporting for {state_name} — STAR/CHIP programs",
)
def encounter_report():
    claims = spark.read.table(f"{silver_schema}.silver_claims")
    members = spark.read.table(f"{silver_schema}.silver_member")
    providers = spark.read.table(f"{silver_schema}.silver_provider")

    tx_claims = (
        claims
        .filter(F.col("state_code") == state_code)
        .filter(F.col("claim_status").isin("Paid", "Adjusted"))
        .filter(
            F.datediff(F.current_date(), F.col("service_date")) <= timely_filing_days
        )
    )

    # Map claim types to 837 format for TX HHSC
    tx_claims = tx_claims.withColumn(
        "encounter_format",
        F.when(F.col("claim_type").isin("Professional", "P"), F.lit("837P"))
        .when(F.col("claim_type").isin("Institutional", "I"), F.lit("837I"))
        .otherwise(F.lit("Other")),
    ).filter(F.col("encounter_format").isin(encounter_formats))

    encounters = (
        tx_claims
        .join(
            members.select(
                "member_id", "medicaid_id", "date_of_birth", "gender",
                "race", "ethnicity", "plan_id",
            ),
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
            "encounter_format",
            "claim_type",
            "place_of_service",
            "procedure_code",
            F.col("diagnosis_code_1").alias("primary_diagnosis_code"),
            "diagnosis_code_2",
            "revenue_code",
            "drg_code",
            "billed_amount",
            "allowed_amount",
            "paid_amount",
            "state_code",
            "plan_id",
            "date_of_birth",
            "gender",
            "race",
            "ethnicity",
            "specialty",
            "taxonomy_code",
            "provider_type",
            F.col("service_units").cast("int").alias("service_units"),
        )
        .withColumn("reporting_period", F.date_trunc("month", F.col("service_date")))
    )

    checked = dq_engine.apply_checks_by_metadata(encounters, gold_checks)
    return dq_engine.get_valid(checked)


@dp.materialized_view(
    name=f"gold_member_summary_{state_code.lower()}",
    comment=f"Member-level HHSC summary for {state_name}",
)
def member_summary():
    claims = spark.read.table(f"{silver_schema}.silver_claims")
    members = spark.read.table(f"{silver_schema}.silver_member")

    tx_member_claims = (
        claims
        .filter(F.col("state_code") == state_code)
        .filter(F.col("claim_status") == "Paid")
        .groupBy("member_id")
        .agg(
            F.count("claim_id").alias("total_claims"),
            F.sum(F.col("paid_amount").cast("decimal(12,2)")).alias("total_paid"),
            F.countDistinct("provider_npi").alias("distinct_providers"),
            F.min("service_date").alias("first_service_date"),
            F.max("service_date").alias("last_service_date"),
            F.sum(F.when(F.col("claim_type").isin("Institutional", "I"), 1).otherwise(0)).alias("inpatient_claims"),
            F.sum(F.when(F.col("claim_type").isin("Professional", "P"), 1).otherwise(0)).alias("professional_claims"),
        )
    )

    return (
        members
        .filter(F.col("state") == state_code)
        .join(tx_member_claims, on="member_id", how="left")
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
            "pcp_npi",
            "plan_id",
            "total_claims",
            "total_paid",
            "distinct_providers",
            "first_service_date",
            "last_service_date",
            "inpatient_claims",
            "professional_claims",
        )
        .withColumn("state_code", F.lit(state_code))
    )
