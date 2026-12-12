PRCL-01 Deliverables: Cleveland Clinics data pipeline
Author: Vinith Xavier Madanu

I built the data warehouse in the CLOUD on AWS (region us-east-2, Ohio), setting it up by hand in the AWS
console. This ZIP also has a Dockerfile, so the same pipeline can be run on any computer without AWS.

Quick start (local, with Docker)
--------------------------------
    docker compose up --build
This runs run_local_pipeline.py in a container. It does two things:
  1. It cleans the 8 CSV files in data/ with my Glue script (3_code_simplified/glue_etl_job.py)
     in its laptop mode, and saves 9 clean tables to output/curated/.
  2. It makes the daily report with my Lambda script (3_code_simplified/lambda_function.py).
     DuckDB stands in for Athena, and the report goes to
     output/reports/2023-12-28/daily_report.html and daily_report.json.
I ran it with Docker on my Windows PC and it finished with exit code 0. It made the same 9 tables
(426 / 24699 / 384 / 19207 / 12000 / 5000 / 7500 / 9000 / 1500 rows) and the same report as AWS
(28 Dec 2023, 9 visits). See screenshots/docker_local_run.png and Figure 112 in the project report.
Without Docker: pip install pyspark==3.5.3 duckdb pandas pyarrow (needs Java 17), then
python run_local_pipeline.py

How the brief's AWS tasks were done
-----------------------------------
1. Raw data in S3     Bucket s3-cleveland-clinics-data-2026. The 8 CSVs are in raw/<table>/, and
                      5 lifecycle rules archive or delete old files.
2. AWS Glue           Crawler cc-raw-crawler worked out the schema (8 raw_ tables). The PySpark job
                      cc-curated-etl cleaned the data and wrote 9 Parquet tables to curated/.
3. Amazon Redshift    Redshift Serverless with a star schema (3 dimension and 5 fact tables), loaded
                      from S3. The row counts matched the CSVs (12000 / 5000 / 7500 / 9000 / 1500),
                      and I ran 9 analysis queries.
4. Lambda + schedule  The Lambda cc-daily-report asks Amazon Athena about visits, revenue and
                      diagnoses, and saves an HTML report and a JSON report in S3. EventBridge
                      Scheduler (the newer version of CloudWatch Events) runs it every day at 9 AM
                      Chicago time. I checked it on 17 Nov 2026: the report was written at 09:00:35.

What's in this ZIP
------------------
Dockerfile                 Builds a container that runs the whole pipeline locally (see Quick start)
docker-compose.yml         One-command local run; mounts data/ and output/
aws_resources.yaml         A record of every AWS resource I built and its settings (bucket, lifecycle
                           rules, IAM roles, Glue crawler and job, Redshift, Athena, Lambda, schedule)
run_local_pipeline.py      The local run: Glue script, then Lambda script, with no AWS needed
README.txt                 This file
screenshots/docker_local_run.png   My Docker run on Windows (docker compose up --build), exit code 0

data/                      The 8 raw CSV files from the problem statement

1_documents/
  Cleveland_Clinics_Project_Report.docx          The full project report, explained step by step, with
                                                 all 110 AWS console screenshots captioned,
                                                 plus the Docker run (Figure 112)
  Cleveland_Clinics_Technical_Documentation.docx A short runbook: resources, settings, how to re-run
                                                 the pipeline and how to clean it up
  Cleveland_Clinics_Code_and_SQL_Guide.docx      Every script, explained in simple words

2_code/  The exact files used in AWS
  1_s3/lifecycle_rules.json.txt                  S3 lifecycle rules (JSON, saved as .txt)
  2_iam/cc-glue-s3-access.json.txt               Permission policy for the Glue job's role (JSON)
  2_iam/cc-lambda-s3-access.json.txt             Permission policy for the Lambda's role (JSON)
  3_glue/glue_etl_job.py                         The Glue PySpark ETL job
  4_redshift/1_create_tables.sql                 Creates the staging and star-schema tables
  4_redshift/2_load_from_s3.sql                  COPY from S3, fills the warehouse, checks row counts
  4_redshift/2_load_from_s3_template.sql         The same script before the bucket and role were filled in
  4_redshift/3_analytics.sql                     The 9 analysis queries
  5_lambda/lambda_function.py                    The daily report Lambda
  6_eventbridge/schedule.txt                     The 9 AM schedule settings

3_code_simplified/  The same programs rewritten in a simpler style, with more comments. These are the
                    versions in the Code and SQL Guide and the ones the Dockerfile runs. I tested
                    them and they give identical results to the AWS versions.

4_notebooks/
  glue_etl_job.ipynb      The Glue job as a notebook. It can be uploaded to AWS Glue Studio or run on a laptop.
  lambda_function.ipynb   The Lambda as a notebook, for reading, with a demo that runs on a laptop

5_sample_daily_report/
  daily_report.pdf        A sample daily report for 2023-12-28 (9 visits), printed from the HTML report
  daily_report.json.txt   The same report as JSON
  These were made with the same Lambda code and data, run locally. Screenshots 101 to 103 in the
  report show the real report in S3, and screenshot 110 shows a run started by the schedule.

Notes
-----
* The JSON and HTML files are saved as .txt and .pdf, so every file is a type the portal accepts.
* To keep the ZIP small, the AWS screenshots are only inside the project report, saved at a smaller
  size, and not repeated as separate files.
* I deleted the Redshift workgroup after running the queries, to avoid charges. The screenshots show
  it working.
* The 12-digit AWS account ID can be seen in some screenshots in the report.
