# Cloud Healthcare Data Pipeline on AWS (Cleveland Clinics)

An end-to-end data engineering pipeline on AWS for eight hospital data tables (appointments, billing, branches, doctors, lab reports, patients, prescriptions and surgeries). Raw CSV files land in Amazon S3, an AWS Glue crawler discovers their schema, and a Glue PySpark job cleans them into curated Parquet tables. The curated data is loaded into an Amazon Redshift Serverless star schema for analytics, and a scheduled AWS Lambda function queries it through Amazon Athena to publish a daily HTML and JSON report every morning at 9 AM Central. The same pipeline also runs on any laptop with one Docker command, no AWS account needed.

**Author:** Vinith Xavier Madanu

---

## Architecture

```mermaid
flowchart LR
    A[8 raw CSV files] -->|upload| B[(S3<br/>raw/ folder)]
    B --> C[Glue Crawler<br/>cc-raw-crawler]
    C --> D[Glue Data Catalog<br/>8 raw_ tables]
    D --> E[Glue PySpark Job<br/>cc-curated-etl]
    E --> F[(S3<br/>curated/ Parquet<br/>9 tables)]
    F -->|COPY| G[Redshift Serverless<br/>star schema<br/>9 analytics queries]
    F --> H[Amazon Athena<br/>workgroup cleveland-clinics]
    I[EventBridge Scheduler<br/>daily 9 AM America/Chicago] --> J[Lambda<br/>cc-daily-report]
    J -->|SQL| H
    J --> K[(S3<br/>reports/ folder<br/>HTML + JSON)]
```

| Step | AWS service | What it does |
|---|---|---|
| 1. Store | Amazon S3 | Bucket with `raw/`, `curated/`, `athena-results/`, `reports/` and `scripts/` folders, plus 5 lifecycle rules |
| 2. Discover | AWS Glue Crawler | Reads the raw CSVs with a custom CSV classifier and registers 8 `raw_` tables in the Glue Data Catalog |
| 3. Transform | AWS Glue job (PySpark, Glue 5.0) | Trims text, standardises IDs, converts Yes/No to booleans and text dates to real dates, removes bad and duplicate rows, adds placeholder rows for missing patients/doctors/branches, and writes 9 Parquet tables |
| 4. Warehouse | Amazon Redshift Serverless | Staging tables plus a star schema (3 dimension and 5 fact tables), loaded with `COPY` from S3 |
| 5. Report | AWS Lambda + Amazon Athena | Queries visits, revenue and diagnoses and writes `daily_report.html` and `daily_report.json` to S3 |
| 6. Schedule | Amazon EventBridge Scheduler | Runs the Lambda every day at 9:00 AM Chicago time (`cron(0 9 * * ? *)`) |
| Security | AWS IAM | Separate least-privilege roles for Glue and Lambda, each limited to the project bucket |

## Tech stack

- **Cloud:** AWS (us-east-2, Ohio): S3, Glue (Crawler, Data Catalog, ETL job), Redshift Serverless, Athena, Lambda, EventBridge Scheduler, IAM, CloudWatch Logs
- **Languages:** Python 3.12, PySpark 3.5, SQL (Redshift and Athena)
- **Formats:** CSV in, Parquet out
- **Local run:** Docker and Docker Compose, PySpark, DuckDB (stands in for Athena), pandas, pyarrow
- **Notebooks:** Jupyter (`.ipynb`) versions of the Glue job and the Lambda function

## Repository layout

```
.
├── 1_documents/                 Project report (all AWS console steps with screenshots),
│                                technical runbook, and a code and SQL guide
├── 2_code/                      The exact files used in AWS
│   ├── 1_s3/                    S3 lifecycle rules (JSON)
│   ├── 2_iam/                   Inline IAM policies for the Glue and Lambda roles (JSON)
│   ├── 3_glue/                  Glue PySpark ETL job
│   ├── 4_redshift/              Create tables, load from S3, 9 analytics queries
│   ├── 5_lambda/                Daily report Lambda function
│   └── 6_eventbridge/           9 AM schedule settings
├── 3_code_simplified/           The same programs in a simpler, heavily commented style
│                                (these are what the Docker run uses)
├── 4_notebooks/                 Glue job and Lambda as Jupyter notebooks
├── 5_sample_daily_report/       Sample report for 2023-12-28 (PDF and JSON)
├── data/                        The 8 raw CSV files
├── screenshots/                 Local Docker run
├── aws_resources.yaml           Record of every AWS resource and its settings
├── run_local_pipeline.py        Runs the Glue job and the Lambda locally, no AWS needed
├── Dockerfile
└── docker-compose.yml
```

JSON files are saved with a `.json.txt` extension so they open in any text viewer.

## Run it locally (no AWS account needed)

You need Docker Desktop (Windows or macOS) or Docker Engine with the Compose plugin (Linux).

```bash
git clone https://github.com/vinithmadanu/Cloud-Healthcare-Data-Pipeline-on-AWS-Cleveland-Clinics-.git
cd Cloud-Healthcare-Data-Pipeline-on-AWS-Cleveland-Clinics-
docker compose up --build
```

The container runs two steps:

1. **Glue step (laptop mode):** the Glue PySpark script cleans the 8 CSV files in `data/` and writes 9 Parquet tables to `output/curated/`.
2. **Lambda step:** the Lambda script builds the daily report, with DuckDB standing in for Athena and a local folder standing in for S3. The report is written to `output/reports/2023-12-28/daily_report.html` and `daily_report.json`.

When it finishes you will see `exited with code 0`. Open `output/reports/2023-12-28/daily_report.html` in a browser to view the report.

**Without Docker:** install Java 17, then

```bash
pip install pyspark==3.5.3 duckdb pandas pyarrow
python run_local_pipeline.py
```

## Results

- **Row counts matched end to end.** After loading Redshift, the fact tables held exactly the expected rows:

  | Fact table | Rows |
  |---|---|
  | appointments | 12,000 |
  | billing_claims | 5,000 |
  | lab_reports | 7,500 |
  | prescriptions | 9,000 |
  | surgeries | 1,500 |

  The local Docker run produces the same 9 curated tables (426 branches, 24,699 doctors, 384 doctor-branch visits, 19,207 patients, plus the 5 fact tables above).
- **9 analytics queries** ran on Redshift: daily visits, monthly trend with moving average, top diagnoses per location, bill distribution by insurer, surgeon success rates, surgery outcomes by type and anesthesia, days from first lab test to first surgery, abnormal lab rate by quarter, and a check that the table distribution and sort design is used by the query planner.
- **Daily report automated.** The EventBridge schedule ran the Lambda on its own at 9:00 AM Central and wrote the report to S3 (verified from the S3 object timestamps). The data ends on 28 Dec 2023, so the report covers that day (9 visits).

## Data quality notes

- Foreign keys rarely match across files, so the Glue job adds placeholder ("inferred") rows to the patient, doctor and branch dimensions instead of dropping facts.
- Billing has no date column, so revenue is reported as running totals.
- Billing and lab report Case IDs match surgery Case IDs, which gives a real link between those tables.

## Cost controls

This was built on a personal AWS account, so cost was kept low on purpose:

- **S3 lifecycle rules (5):** raw files move to Standard-IA after 30 days and Glacier Instant Retrieval after 90, then expire after a year; curated data moves to Standard-IA after 60 days; Athena results expire after 7 days; reports expire after 90 days; incomplete uploads are cleaned up after 1 day.
- **Redshift Serverless capped:** 8 RPU base capacity with a usage limit of 8 RPU-hours per day.
- **Small Glue job:** 2 G.1X workers.
- **Torn down after use:** the Redshift Serverless workgroup and namespace were deleted once the load and analytics were verified.
- **Local option:** the Docker version reproduces the pipeline for free.

## Documentation

The `1_documents/` folder has the full write-up:

- **Project Report:** every step in the AWS console, explained for beginners, with captioned screenshots
- **Technical Documentation:** a short runbook covering resources, settings, how to re-run and how to clean up
- **Code and SQL Guide:** every script explained line by line
