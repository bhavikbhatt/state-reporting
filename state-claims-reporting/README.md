# State Claims Reporting — Databricks Reference Architecture

A production-ready example of multi-state Medicaid/managed care claims reporting built on Databricks, using:

- **Lakeflow Spark Declarative Pipelines (SDP)** for bronze-to-silver-to-gold ETL
- **Databricks Asset Bundles (DABs)** for configuration management and multi-environment deployment
- **Databricks DQX** for declarative data quality checks at every layer

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                       Landing Zone (Volumes)                            │
│  /Volumes/{catalog}/landing/member/   ← CSV/JSON files per domain      │
│  /Volumes/{catalog}/landing/claims/                                     │
│  /Volumes/{catalog}/landing/provider/                                   │
│  /Volumes/{catalog}/landing/pharmacy/                                   │
└──────────────────────────┬──────────────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────────────┐
│              Bronze-to-Silver Pipelines (1 per domain)                  │
│                                                                         │
│  SAME CODE, DIFFERENT CONFIG                                            │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐               │
│  │  Member   │  │  Claims  │  │ Provider │  │ Pharmacy │               │
│  │ Pipeline  │  │ Pipeline │  │ Pipeline │  │ Pipeline │               │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘  └────┬─────┘               │
│       │              │              │              │                     │
│  Each runs the same Python code with domain-specific                    │
│  configuration (paths, schema hints, DQX checks)                        │
│       │              │              │              │                     │
│       ▼              ▼              ▼              ▼                     │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐             │
│  │ bronze_ │    │ bronze_ │    │ bronze_ │    │ bronze_  │             │
│  │ member  │    │ claims  │    │ provider│    │ pharmacy │             │
│  └────┬────┘    └────┬────┘    └────┬────┘    └────┬─────┘             │
│       │ DQX          │ DQX         │ DQX         │ DQX                 │
│       ▼              ▼              ▼              ▼                     │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐             │
│  │ silver_ │    │ silver_ │    │ silver_ │    │ silver_  │             │
│  │ member  │    │ claims  │    │ provider│    │ pharmacy │             │
│  └─────────┘    └─────────┘    └─────────┘    └─────────┘              │
│  + quarantine_*  tables for rows failing DQX checks                     │
└──────────────────────────┬──────────────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────────────┐
│              Gold Pipelines (1 per state)                                │
│                                                                         │
│  STATE-SPECIFIC CODE + STATE-SPECIFIC CONFIG                            │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                              │
│  │ New York │  │California│  │  Texas   │  ... (add more states)       │
│  │ Pipeline │  │ Pipeline │  │ Pipeline │                               │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘                              │
│       │              │              │                                    │
│  State-specific business rules, plan filters,                           │
│  timely filing windows, encounter formats                               │
│       │              │              │                                    │
│       ▼              ▼              ▼                                    │
│  gold_encounter_  gold_encounter_  gold_encounter_                      │
│  report_ny        report_ca        report_tx                            │
│  gold_member_     gold_pharmacy_   gold_member_                         │
│  summary_ny       report_ca        summary_tx                           │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Project Structure

```
state-claims-reporting/
├── databricks.yml                           # Bundle config: variables, targets (dev/staging/prod)
├── README.md
│
├── resources/                               # Pipeline resource definitions (YAML)
│   ├── bronze_silver_member.pipeline.yml    #   Member domain → same code, member config
│   ├── bronze_silver_claims.pipeline.yml    #   Claims domain → same code, claims config
│   ├── bronze_silver_provider.pipeline.yml  #   Provider domain → same code, provider config
│   ├── bronze_silver_pharmacy.pipeline.yml  #   Pharmacy domain → same code, pharmacy config
│   ├── gold_ny.pipeline.yml                 #   NY-specific gold pipeline
│   ├── gold_ca.pipeline.yml                 #   CA-specific gold pipeline
│   └── gold_tx.pipeline.yml                 #   TX-specific gold pipeline
│
└── src/
    ├── bronze_to_silver/                    # SHARED code for all domains
    │   └── transformations/
    │       ├── 01_bronze_ingest.py          #   Config-driven Auto Loader ingestion
    │       └── 02_silver_validate.py        #   Config-driven DQX validation + quarantine
    │
    ├── dqx_checks/                          # DQX quality rule YAML files
    │   ├── member_checks.yml                #   Member-specific checks
    │   ├── claims_checks.yml                #   Claims-specific checks
    │   ├── provider_checks.yml              #   Provider-specific checks
    │   └── pharmacy_checks.yml              #   Pharmacy-specific checks
    │
    └── gold/                                # State-specific gold transformations
        ├── common/
        │   └── state_reporting_checks.yml   #   Shared DQX checks for gold output
        ├── ny/transformations/
        │   └── gold_reports.py              #   NY encounter + member reports
        ├── ca/transformations/
        │   └── gold_reports.py              #   CA Medi-Cal encounter + pharmacy reports
        └── tx/transformations/
            └── gold_reports.py              #   TX HHSC STAR/CHIP encounter + member reports
```

---

## Key Design Decisions

### 1. One Codebase, Many Domains (Bronze-to-Silver)

The bronze-to-silver layer uses **two Python files** for all domains. The pipeline's `configuration` block sets:

| Config Key | Purpose | Example |
|---|---|---|
| `domain` | Drives table names (`bronze_{domain}`, `silver_{domain}`) | `member` |
| `landing_path` | Volume path for raw files | `/Volumes/claims_dev/landing/member` |
| `landing_format` | File format | `csv` |
| `landing_schema_hints` | Auto Loader column type hints | `member_id STRING, ...` |
| `dqx_checks_path` | Path to domain-specific DQX YAML | `.../member_checks.yml` |

No domain-specific `if/else` logic exists in the Python code. Adding a new domain (e.g., `eligibility`) requires only:
1. A new `resources/bronze_silver_eligibility.pipeline.yml` with the right config
2. A new `src/dqx_checks/eligibility_checks.yml`

### 2. DQX for Data Quality

[Databricks DQX](https://databrickslabs.github.io/dqx/docs/guide/) provides declarative quality checks defined in YAML:

```yaml
# Example from claims_checks.yml
- name: paid_not_exceed_billed
  criticality: warn
  check:
    function: sql_expression
    arguments:
      expression: "paid_amount IS NULL OR CAST(paid_amount AS DECIMAL(12,2)) <= CAST(billed_amount AS DECIMAL(12,2))"
      msg: "paid_amount should not exceed billed_amount"
```

- **`error` criticality** → row quarantined (written to `quarantine_{domain}` table only)
- **`warn` criticality** → row passes through to silver with warning metadata attached

DQX checks are loaded at pipeline startup and applied as a streaming transformation inside the SDP pipeline.

### 3. State-Specific Gold Pipelines

Each state has its own pipeline with:
- **State-specific Python code** — different joins, filters, and business rules
- **State-specific config** — timely filing days, plan IDs, program types
- **Shared DQX checks** — common reporting-quality checks from `state_reporting_checks.yml`

### 4. Multi-Environment with Asset Bundles

The `databricks.yml` defines three targets:

| Target | Mode | Catalog | Use |
|---|---|---|---|
| `dev` | `development` | `claims_dev` | Local development |
| `staging` | *(default)* | `claims_staging` | Pre-production validation |
| `prod` | `production` | `claims_prod` | Production reporting |

All pipelines inherit the target's catalog and schema variables automatically.

---

## Deployment

### Prerequisites

1. Databricks CLI installed and configured with profiles (`dev-profile`, `staging-profile`, `prod-profile`)
2. Unity Catalog with catalogs `claims_dev`, `claims_staging`, `claims_prod`
3. Landing volumes created at `/Volumes/{catalog}/landing/{domain}/`
4. DQX installed as a cluster library or via `%pip install databricks-labs-dqx`

### Commands

```bash
# Validate the bundle configuration
databricks bundle validate

# Deploy to dev (default target)
databricks bundle deploy

# Run a specific pipeline
databricks bundle run bronze_silver_member
databricks bundle run gold_ny

# Deploy to production
databricks bundle deploy -t prod

# Run all bronze-to-silver pipelines in prod
databricks bundle run bronze_silver_member -t prod
databricks bundle run bronze_silver_claims -t prod
databricks bundle run bronze_silver_provider -t prod
databricks bundle run bronze_silver_pharmacy -t prod

# Tear down dev environment
databricks bundle destroy
```

---

## Adding a New Domain

To add a new extract domain (e.g., `eligibility`):

1. **Create the pipeline resource:**

```yaml
# resources/bronze_silver_eligibility.pipeline.yml
resources:
  pipelines:
    bronze_silver_eligibility:
      name: "[${bundle.target}] Claims ETL - Eligibility"
      catalog: ${var.catalog}
      target: ${var.silver_schema}
      libraries:
        - glob:
            include: ../src/bronze_to_silver/transformations/**
      root_path: ../src/bronze_to_silver
      serverless: true
      photon: true
      configuration:
        domain: "eligibility"
        landing_path: "${var.landing_volume_base}/eligibility"
        landing_format: "csv"
        landing_schema_hints: "eligibility_id STRING, member_id STRING, ..."
        dqx_checks_path: "${var.dqx_checks_base}/eligibility_checks.yml"
        # ... other standard config keys
```

2. **Create the DQX checks:**

```yaml
# src/dqx_checks/eligibility_checks.yml
- criticality: error
  check:
    function: is_not_null_and_not_empty
    arguments:
      column: eligibility_id
# ... more checks
```

No Python code changes needed.

---

## Adding a New State

To add a new state (e.g., Florida):

1. **Create the pipeline resource:** `resources/gold_fl.pipeline.yml`
2. **Create the transformation code:** `src/gold/fl/transformations/gold_reports.py`
3. Optionally add FL-specific DQX checks

The gold Python code is state-specific because each state has different:
- Medicaid plan IDs and program types
- Timely filing windows
- Encounter format requirements (837P, 837I, etc.)
- Carve-out and behavioral health rules
- Demographic and disparity reporting mandates

---

## DQX Check Functions Reference

| Function | Purpose | Example Use |
|---|---|---|
| `is_not_null` | Column must not be null | Primary keys |
| `is_not_null_and_not_empty` | Not null and not empty string | Required fields |
| `is_unique` | Composite uniqueness | `[claim_id]` |
| `is_in_list` | Value in allowed set | Claim status codes |
| `regex_match` | Regex pattern match | NPI format, SSN format |
| `sql_expression` | Arbitrary SQL boolean | Date ranges, cross-column checks |

Full reference: https://databrickslabs.github.io/dqx/docs/reference/quality_checks/

---

## References

- [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/)
- [Databricks Asset Bundles](https://docs.databricks.com/dev-tools/bundles/)
- [Databricks DQX](https://databrickslabs.github.io/dqx/docs/guide/)
- [Unity Catalog](https://docs.databricks.com/en/data-governance/unity-catalog/)
