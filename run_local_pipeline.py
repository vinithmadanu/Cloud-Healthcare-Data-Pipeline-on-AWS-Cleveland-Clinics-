"""
Run my whole Cleveland Clinics pipeline on one computer (or in Docker), with no AWS account.

It does the same two jobs as my AWS build:
  Step 1 (like AWS Glue):   clean the 8 CSV files in data/ and save 9 clean Parquet tables
                            -> output/curated/<table>/
  Step 2 (like AWS Lambda): make the daily report from the clean tables
                            -> output/reports/<date>/daily_report.html and daily_report.json

It uses my own scripts from 3_code_simplified/ without changing them:
  - glue_etl_job.py runs in its laptop mode (Spark on this computer instead of AWS Glue).
  - lambda_function.py runs with a "pretend AWS": DuckDB answers the Athena questions from
    the clean Parquet files, and the report files are saved to a folder instead of S3.

Run it with Docker:      docker compose up --build
Or without Docker:       pip install pyspark==3.5.3 duckdb pandas pyarrow   (Java 17 is needed for Spark)
                         python run_local_pipeline.py
"""
import importlib.util
import os
import sys
import types

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_FOLDER = os.environ.get("DATA_FOLDER", os.path.join(HERE, "data"))
OUTPUT_FOLDER = os.environ.get("OUTPUT_FOLDER", os.path.join(HERE, "output"))
CURATED_FOLDER = os.path.join(OUTPUT_FOLDER, "curated")
CODE_FOLDER = os.path.join(HERE, "3_code_simplified")


def load_my_script(file_name):
    """Load one of my scripts from 3_code_simplified/ so I can call its functions."""
    path = os.path.join(CODE_FOLDER, file_name)
    spec = importlib.util.spec_from_file_location(file_name[:-3], path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ---------------------------------------------------------------------
# Step 1: clean the data (my Glue job, in laptop mode)
# ---------------------------------------------------------------------
def step_1_clean_the_data():
    print("Step 1: cleaning the 8 CSV files with my Glue script (laptop mode)")
    glue_job = load_my_script("glue_etl_job.py")
    glue_job.run_on_my_laptop(DATA_FOLDER, CURATED_FOLDER)


# ---------------------------------------------------------------------
# Step 2: make the daily report (my Lambda function, with pretend AWS)
# ---------------------------------------------------------------------
def step_2_make_the_report():
    print("Step 2: making the daily report with my Lambda script")

    # Pretend Athena: DuckDB reads the clean Parquet files and answers the same SQL
    database = duckdb.connect()
    for name in ["appointments", "branches", "billing_claims"]:
        database.execute(f"CREATE VIEW curated_{name} AS "
                         f"SELECT * FROM read_parquet('{CURATED_FOLDER}/{name}/*.parquet')")

    class PretendAthena:
        def __init__(self):
            self.questions = {}

        def start_query_execution(self, QueryString, **other):
            query_id = str(len(self.questions))
            self.questions[query_id] = QueryString
            return {"QueryExecutionId": query_id}

        def get_query_execution(self, QueryExecutionId):
            return {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

        def stop_query_execution(self, QueryExecutionId):
            pass

        def get_query_results(self, QueryExecutionId, MaxResults, NextToken=None):
            # Answer in the same shape as real Athena: the first row is the column names
            result = database.execute(self.questions[QueryExecutionId])
            names = [d[0] for d in result.description]
            rows = [{"Data": [{"VarCharValue": n} for n in names]}]
            for r in result.fetchall():
                rows.append({"Data": [{"VarCharValue": None if v is None else str(v)} for v in r]})
            return {"ResultSet": {"Rows": rows}}

    # Pretend S3: save the report files in output/ instead of uploading them
    class PretendS3:
        def put_object(self, Bucket, Key, Body, ContentType):
            path = os.path.join(OUTPUT_FOLDER, Key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(Body)
            print("  saved", path)

    pretend_boto3 = types.ModuleType("boto3")
    pretend_boto3.client = lambda service: PretendAthena() if service == "athena" else PretendS3()
    sys.modules["boto3"] = pretend_boto3

    # The same settings I typed into the Lambda console
    os.environ["REPORT_BUCKET"] = "s3-cleveland-clinics-data-2026"
    os.environ["ATHENA_WORKGROUP"] = "cleveland-clinics"
    os.environ["REPORT_DATE_MODE"] = "latest"

    lambda_function = load_my_script("lambda_function.py")
    result = lambda_function.lambda_handler({}, None)
    print("  result:", result)


if __name__ == "__main__":
    step_1_clean_the_data()
    step_2_make_the_report()
    print("Done. Open output/reports/<date>/daily_report.html to see the report.")
