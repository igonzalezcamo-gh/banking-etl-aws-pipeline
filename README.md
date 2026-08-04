# Banking ETL Pipeline on AWS

An end-to-end batch ETL pipeline that ingests raw banking transaction data, applies data quality rules and a rule-based fraud risk flag, and makes the curated data queryable via serverless SQL — built on AWS Glue, S3, and Athena.

This project mirrors the layered ETL logic (raw → curated) I used in traditional tool like AbInitio, re-implemented natively in AWS.

## Architecture

```mermaid
flowchart TD
    A[S3 - raw zone<br/>PaySim CSV] --> B[Glue Crawler<br/>infers schema]
    B --> C[Glue Data Catalog]
    C --> D[Glue Job - PySpark<br/>data quality + business rules]
    D --> E[S3 - curated zone<br/>Parquet, partitioned by type]
    E --> F[Glue Crawler #2]
    F --> G[Amazon Athena<br/>SQL queries]
```

## Tech Stack

| Service | Purpose |
|---|---|
| Amazon S3 | Storage for raw and curated data layers |
| AWS Glue Crawler | Automatic schema detection and cataloging |
| AWS Glue Data Catalog | Central metadata repository |
| AWS Glue Job (PySpark) | Data transformation engine |
| Amazon Athena | Serverless SQL querying |
| IAM | Least-privilege access control |
| Python (pandas, boto3) | Local data prep and AWS scripting |

## Dataset

[PaySim — Synthetic Financial Datasets For Fraud Detection](https://www.kaggle.com/datasets/ealaxi/paysim1) (Kaggle), a mobile money transaction simulator. The full dataset has ~6.36M rows with only 8,213 labeled fraud cases (~0.13%).

For development, I generated a 200k-row sample that **keeps every fraud case intact** and fills the remainder with a random non-fraud sample — preserving enough fraud signal to write meaningful analytical queries while keeping the dataset lightweight to iterate on.

## Curated Data — Schema & Partitioning

After transformation, the curated table includes two derived columns (`saldo_origen_consistente`, `risk_flag`) and is partitioned by transaction `type`:

![Curated schema](docs/images/curated-schema.png)

![S3 partitions](docs/images/s3-partitions.png)

## Data Quality & Business Rules

Implemented in the Glue Job (`glue_jobs/transform_transactions.py`):

- **Invalid amounts**: rows with `amount <= 0` are filtered out.
- **Duplicates**: exact duplicate rows are dropped.
- **Balance consistency flag** (`saldo_origen_consistente`): flags whether the origin account balance matches the expected value after the transaction. Flagged rather than dropped, to preserve rows for investigation rather than silently discarding anomalies — a deliberate choice, since in a banking context, unusual rows are often the most valuable ones to keep visible. *(See the "Data Quality Fix" section below for details on how this rule evolved.)*
- **Risk flag** (`risk_flag`): a simple heuristic marking transactions as high-risk when they are `TRANSFER` or `CASH_OUT`, exceed $200,000, **and** fully empty the origin account balance — a pattern consistent with account-draining fraud.


## Query Results

Full queries in [`queries/athena_queries.sql`](queries/athena_queries.sql).

**Transaction volume and amount by type:**

![Query 1 results](docs/images/query1-volume-by-type.png)

**Risk flag validated against real fraud labels** (on TRANSFER/CASH_OUT transactions):

![Risk flag validation](docs/images/query3-risk-validation.png)

| risk_flag | isFraud | count | Interpretation |
|---|---|---|---|
| 1 | 1 | 5,306 | True positive |
| 0 | 1 | 2,891 | False negative (missed fraud) |
| 0 | 0 | 83,473 | True negative |
| 1 | 0 | 0 | False positive |

**Precision: 100% — Recall: ~64.7%**. The heuristic never raised a false alarm in this sample, but missed roughly a third of real fraud cases — a trade-off that would, in a production setting, be tuned based on the business cost of investigating a false positive vs. missing a real fraud case.

## Data Quality Fix — Balance Consistency Logic (v1.1)

The initial version of the `saldo_origen_consistente` rule had three separate issues, found and fixed iteratively:

1. **Wrong formula for `CASH_IN`**: the rule assumed money always leaves the origin account (`oldbalance - amount = newbalance`). This is incorrect for `CASH_IN`, where money *enters* the account. Fixed with type-conditional logic (addition for `CASH_IN`, subtraction otherwise).
2. **Exact equality on floating-point values**: comparing with `==` failed on legitimate values due to decimal precision errors inherent to floating-point arithmetic.
3. **Unrounded comparison result**: even after rounding monetary fields to 2 decimals, the *result* of the subtraction could still carry binary precision noise (e.g. `0.0100000002` instead of `0.01`). Fixed by rounding the difference itself before comparing against the tolerance threshold.

**Result after the fix** — `CASH_IN` inconsistencies dropped from 3,075 (all noise) to 2 (genuine anomalies):

![Query 5 after fix](docs/images/query5-fix-result.png)

The remaining `false` cases across all transaction types are now genuine anomalies, not rounding artifacts — confirmed by inspecting the smallest remaining differences, which start at $0.32, with no cases left in the $0.01–$0.02 noise range that the fix targeted.

This progression — flawed formula → precision bug → rounding-of-result bug — is documented here intentionally, reflecting how data quality rules are refined iteratively in real pipeline development.

## Repository Structure

```
banking-etl-aws-pipeline/
├── glue_jobs/
│   └── transform_transactions.py   # PySpark transformation script
├── queries/
│   └── athena_queries.sql          # Analytical queries with commentary
├── scripts/
│   └── generate_sample.py          # Fraud-preserving sampling script
├── docs/images/                     # Screenshots referenced in this README
├── data/raw/                        # (gitignored) local raw data
└── README.md
```

## Traditional ETL vs. AWS — Mapping

| Traditional (PowerCenter / Ab Initio / Oracle) | AWS equivalent used here |
|---|---|
| Source/target flat file definitions | S3 raw/curated zones |
| Repository metadata | Glue Data Catalog |
| Mapping / graph transformations | Glue Job (PySpark) |
| Workflow monitor | Glue job run monitoring / CloudWatch |
| SQL override / lookup queries | Athena |

## Cost Management

All resources were built and tested under a **$15/month AWS Budget alarm** with alerts at 70/90/100%. Individual runs (crawler, Glue job) cost fractions of a cent each on this dataset size — full development cost for this project stayed under $1.

## Next Steps

This project is complete as a standalone piece demonstrating core AWS Glue/S3/Athena fundamentals. A separate, more advanced project will build on these same concepts with Step Functions orchestration and Terraform-managed infrastructure.

## Author

Built by [Ivan Gonzalez Camo](https://www.linkedin.com/in/ivan-gonzalez-camo/) as part of a hands-on transition from traditional ETL tooling (Ab Initio) into AWS-native data engineering.