"""
Gold Reporting — California

CA-specific Medi-Cal encounter reporting with carve-out handling and
managed care plan filtering. Reads from shared silver tables and applies
CA business rules before final output.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

state_code = spark.conf.get("state_code")
state_name = spark.conf.get("state_name")
silver_schema = spark.conf.get("silver_schema")
dqx_checks_path = spark.conf.get("dqx_checks_path")
timely_filing_days = int(spark.conf.get("ca_timely_filing_days", "180"))
medi_cal_plan_ids = spark.conf.get("ca_medi_cal_plan_ids", "").split(",")
include_carve_outs = spark.conf.get("ca_include_carve_outs", "true").lower() == "true"

ws = WorkspaceClient()
dq_engine = DQEngine(ws)
gold_checks = dq_engine.load_checks_from_workspace(dqx_checks_path)


@dp.materialized_view(
    name=f"gold_encounter_report_{state_code.lower()}",
    comment=f"Medi-Cal encounter reporting for {state_name} — managed care plan filtered",
)
def encounter_report():
    claims = spark.read.table(f"{silver_schema}.silver_claims")
    members = spark.read.table(f"{silver_schema}.silver_member")
    providers = spark.read.table(f"{silver_schema}.silver_provider")
    pharmacy = spark.read.table(f"{silver_schema}.silver_pharmacy")

    # CA filters Medi-Cal managed care plan members
    ca_members = (
        members
        .filter(F.col("state") == state_code)
        .filter(F.col("plan_id").isin(medi_cal_plan_ids))
    )

    medical_encounters = (
        claims
        .filter(F.col("state_code") == state_code)
        .filter(F.col("claim_status").isin("Paid", "Adjusted"))
        .filter(
            F.datediff(F.col("adjudication_date"), F.col("service_date")) <= timely_filing_days
        )
        .join(
            ca_members.select("member_id", "medicaid_id", "date_of_birth", "gender", "plan_id"),
            on="member_id",
            how="inner",
        )
        .join(
            providers.select("npi", "specialty", "taxonomy_code"),
            on=F.col("provider_npi") == F.col("npi"),
            how="left",
        )
        .select(
            "claim_id",
            "member_id",
            "medicaid_id",
            "provider_npi",
            "service_date",
            "claim_type",
            "place_of_service",
            "procedure_code",
            F.col("diagnosis_code_1").alias("primary_diagnosis_code"),
            "revenue_code",
            "drg_code",
            "billed_amount",
            "allowed_amount",
            "paid_amount",
            "state_code",
            "plan_id",
            "date_of_birth",
            "gender",
            "specialty",
        )
        .withColumn("encounter_type", F.lit("Medical"))
        .withColumn("reporting_period", F.date_trunc("month", F.col("service_date")))
    )

    checked = dq_engine.apply_checks_by_metadata(medical_encounters, gold_checks)
    return dq_engine.get_valid(checked)


@dp.materialized_view(
    name=f"gold_pharmacy_report_{state_code.lower()}",
    comment=f"Medi-Cal pharmacy encounter reporting for {state_name}",
)
def pharmacy_report():
    pharmacy = spark.read.table(f"{silver_schema}.silver_pharmacy")
    members = spark.read.table(f"{silver_schema}.silver_member")

    ca_members = (
        members
        .filter(F.col("state") == state_code)
        .filter(F.col("plan_id").isin(medi_cal_plan_ids))
    )

    return (
        pharmacy
        .filter(F.col("state_code") == state_code)
        .join(
            ca_members.select("member_id", "medicaid_id", "plan_id"),
            on="member_id",
            how="inner",
        )
        .select(
            "rx_claim_id",
            "member_id",
            "medicaid_id",
            "prescriber_npi",
            "pharmacy_npi",
            "fill_date",
            "ndc_code",
            "drug_name",
            "generic_name",
            "quantity_dispensed",
            "days_supply",
            "ingredient_cost",
            "dispensing_fee",
            "copay_amount",
            "plan_paid_amount",
            "plan_id",
            F.lit(state_code).alias("state_code"),
        )
        .withColumn("reporting_period", F.date_trunc("month", F.col("fill_date")))
    )
