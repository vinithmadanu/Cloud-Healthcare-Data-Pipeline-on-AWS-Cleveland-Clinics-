"""AWS Glue PySpark job: clean the raw CSVs crawled into the Glue Data Catalog and
write curated, typed Parquet tables to S3 (registered back in the catalog for
Athena), optionally also loading them into Amazon Redshift.

The cleaning rules match the local pandas ETL (etl/transform.py):
  * trim text, upper-case IDs, Yes/No -> boolean, M/d/yyyy -> date
  * drop rows missing a required value, de-duplicate on the business key
  * IDs referenced by fact tables but missing from patients/doctors/branches are
    added to those dimensions as inferred members (is_inferred = true)

Glue job parameters (set in cloud/aws/template.yaml):
  --JOB_NAME            set by Glue
  --DATABASE            Glue database holding the crawled raw tables
  --TABLE_PREFIX        prefix the crawler gave raw tables (default "raw_")
  --CURATED_PATH        s3://bucket/curated/
  --REDSHIFT_CONNECTION (optional) name of a Glue JDBC connection to Redshift
  --REDSHIFT_TMP_DIR    (optional) s3://bucket/tmp/redshift/ used for the load

Run the same transformation locally (needs `pip install pyspark` and Java 17):
  python cloud/aws/glue/glue_etl_job.py --local --data-dir "/path/to/csvs" --out /tmp/curated
"""
from __future__ import annotations

import re
import sys

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

TABLES = ["branches", "doctors", "patients", "appointments", "billing",
          "lab_reports", "prescriptions", "surgeries"]


# ------------------------------------------------------------------ helpers
def normalize_columns(df: DataFrame) -> DataFrame:
    """'Out-of-Pocket Expenses' -> out_of_pocket_expenses; everything as trimmed string."""
    for c in df.columns:
        new = re.sub(r"[^0-9a-z]+", "_", c.strip().lower()).strip("_")
        df = df.withColumnRenamed(c, new)
    return df.select([F.nullif(F.trim(F.col(c).cast("string")), F.lit("")).alias(c) for c in df.columns])


def yes_no(c: str):
    v = F.lower(F.col(c))
    return F.when(v.isin("yes", "y", "true", "1"), True).when(v.isin("no", "n", "false", "0"), False)


def to_date(c: str):
    return F.to_date(F.col(c), "M/d/yyyy")


def upper_id(c: str):
    return F.upper(F.col(c))


def dedupe(df: DataFrame, key: str, order_col: str) -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.col(order_col).cast("long"))
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def require(df: DataFrame, cols: list[str]) -> DataFrame:
    return df.dropna(subset=cols)


# --------------------------------------------------------------- transform
def transform(raw: dict[str, DataFrame]) -> dict[str, DataFrame]:
    r = {k: normalize_columns(v) for k, v in raw.items()}
    out: dict[str, DataFrame] = {}

    b = dedupe(require(r["branches"], ["branch_id"]), "branch_id", "sl_no")
    out["branches"] = b.select(
        upper_id("branch_id").alias("branch_id"),
        F.col("location"),
        yes_no("ot_available").alias("ot_available"),
        yes_no("inhouse_anesthetician").alias("inhouse_anesthetician"),
        F.col("no_of_ots").cast("int").alias("num_operation_theatres"),
        yes_no("inhouse_pharmacy").alias("inhouse_pharmacy"),
        yes_no("inhouse_nutritionist").alias("inhouse_nutritionist"),
        F.col("inpatient_rooms").cast("int").alias("inpatient_rooms"),
        yes_no("luxury_suite_rooms").alias("luxury_suite_rooms"),
        yes_no("prayer_room").alias("prayer_room"),
        yes_no("kids_play_area").alias("kids_play_area"),
        F.lit(False).alias("is_inferred"),
    )

    d = dedupe(require(r["doctors"], ["doctor_id"]), "doctor_id", "sl_no")
    out["doctors"] = d.select(
        upper_id("doctor_id").alias("doctor_id"),
        F.col("doctor_name"),
        F.col("specialization"),
        F.col("qualification"),
        F.col("surgery_experience").cast("int").alias("surgery_experience"),
        upper_id("practicing_branch").alias("practicing_branch_id"),
        F.lit(False).alias("is_inferred"),
    )
    # "['FR33', 'MA60']" -> one row per doctor/branch
    out["doctor_branch_visits"] = (
        d.select(upper_id("doctor_id").alias("doctor_id"),
                 F.explode(F.regexp_extract_all(F.upper(F.coalesce(F.col("other_branches_visited"), F.lit(""))),
                                                F.lit(r"([A-Z]{2}\d+)"), 1)).alias("branch_id"))
        .dropDuplicates()
    )

    p = dedupe(require(r["patients"], ["patient_id"]), "patient_id", "sl_no")
    out["patients"] = p.select(
        upper_id("patient_id").alias("patient_id"),
        to_date("date_of_registration").alias("registration_date"),
        to_date("date_of_first_consultation").alias("first_consultation_date"),
        to_date("date_of_latest_consultation").alias("latest_consultation_date"),
        F.when(F.col("overall_satisfaction_rating").cast("int").between(1, 5),
               F.col("overall_satisfaction_rating").cast("int")).alias("satisfaction_rating"),
        yes_no("admission").alias("admitted"),
        yes_no("surgery_underwent").alias("surgery_underwent"),
        F.col("total_number_of_visits").cast("int").alias("total_visits"),
        F.lit(False).alias("is_inferred"),
    )

    a = r["appointments"].select(
        F.col("serial_no").cast("int").alias("appointment_id"),
        F.col("case_id").cast("long").alias("case_id"),
        upper_id("patient_id").alias("patient_id"),
        upper_id("branch_id").alias("branch_id"),
        to_date("date_of_consultation").alias("consultation_date"),
        upper_id("requested_doctor_id").alias("requested_doctor_id"),
        upper_id("consulted_doctor_id").alias("consulted_doctor_id"),
        F.col("reason_for_visit").alias("visit_reason"),
        F.col("diagnosis"),
        F.col("prescribed_medication"),
        yes_no("followup_required").alias("followup_required"),
        yes_no("nutritionist_recommended").alias("nutritionist_recommended"),
    )
    a = require(a, ["appointment_id", "case_id", "patient_id", "branch_id", "consultation_date"])
    out["appointments"] = dedupe(a, "appointment_id", "appointment_id")

    bc = r["billing"].select(
        F.col("claim_id").cast("long").alias("claim_id"),
        F.col("case_id").cast("long").alias("case_id"),
        upper_id("patient_id").alias("patient_id"),
        upper_id("branch_id").alias("branch_id"),
        F.col("insurance_provider"),
        F.round(F.col("total_bill").cast("double"), 2).cast("decimal(12,2)").alias("total_bill"),
        F.round(F.col("amount_covered").cast("double"), 2).cast("decimal(12,2)").alias("amount_covered"),
        F.round(F.col("out_of_pocket_expenses").cast("double"), 2).cast("decimal(12,2)").alias("out_of_pocket"),
        F.initcap("claim_status").alias("claim_status"),
    )
    bc = require(bc, ["claim_id", "case_id", "patient_id", "branch_id", "total_bill", "claim_status"])
    bc = bc.filter((F.col("total_bill") >= 0) & (F.col("amount_covered") >= 0) & (F.col("out_of_pocket") >= 0))
    bc = bc.filter(F.col("claim_status").isin("Approved", "Pending", "Rejected"))
    out["billing_claims"] = dedupe(bc, "claim_id", "claim_id")

    lr = r["lab_reports"].select(
        F.col("report_id").cast("long").alias("report_id"),
        F.col("case_id").cast("long").alias("case_id"),
        upper_id("patient_id").alias("patient_id"),
        upper_id("branch_id").alias("branch_id"),
        F.col("test_name"),
        to_date("test_date").alias("test_date"),
        F.initcap("result").alias("result"),
    )
    lr = require(lr, lr.columns).filter(F.col("result").isin("Normal", "Abnormal"))
    out["lab_reports"] = dedupe(lr, "report_id", "report_id")

    rx = r["prescriptions"].select(
        F.col("bill_id").cast("long").alias("prescription_id"),
        upper_id("patient_id").alias("patient_id"),
        upper_id("doctor_id").alias("doctor_id"),
        F.col("medication_name").alias("medication"),
        F.regexp_replace(F.lower("dosage"), " ", "").alias("dosage"),
        F.when(F.col("quantity").cast("int") > 0, F.col("quantity").cast("int")).alias("quantity"),
        yes_no("pharmacy_availability").alias("pharmacy_available"),
        to_date("issued_date").alias("issued_date"),
    )
    rx = require(rx, ["prescription_id", "patient_id", "doctor_id", "medication", "issued_date"])
    out["prescriptions"] = dedupe(rx, "prescription_id", "prescription_id")

    s = r["surgeries"].select(
        F.col("case_id").cast("long").alias("surgery_case_id"),
        upper_id("patient_id").alias("patient_id"),
        upper_id("doctor_id").alias("doctor_id"),
        upper_id("branch_id").alias("branch_id"),
        F.col("surgery_type"),
        to_date("surgery_date").alias("surgery_date"),
        F.initcap("anesthesia_type").alias("anesthesia_type"),
        F.initcap("surgery_outcome").alias("outcome"),
        F.col("surgery_duration_hours").cast("double").alias("duration_hours"),
        F.col("recovery_period_days").cast("int").alias("recovery_days"),
    )
    s = require(s, ["surgery_case_id", "patient_id", "doctor_id", "branch_id", "surgery_type", "surgery_date"])
    out["surgeries"] = dedupe(s, "surgery_case_id", "surgery_case_id")

    _add_inferred_members(out)
    return out


def _add_inferred_members(t: dict[str, DataFrame]) -> None:
    refs = {
        "branches": ("branch_id", [("doctors", "practicing_branch_id"), ("doctor_branch_visits", "branch_id"),
                                   ("appointments", "branch_id"), ("billing_claims", "branch_id"),
                                   ("lab_reports", "branch_id"), ("surgeries", "branch_id")]),
        "doctors": ("doctor_id", [("appointments", "requested_doctor_id"), ("appointments", "consulted_doctor_id"),
                                  ("prescriptions", "doctor_id"), ("surgeries", "doctor_id")]),
        "patients": ("patient_id", [("appointments", "patient_id"), ("billing_claims", "patient_id"),
                                    ("lab_reports", "patient_id"), ("prescriptions", "patient_id"),
                                    ("surgeries", "patient_id")]),
    }
    # Branch prefix -> location where the 2-letter prefix is unambiguous (CU -> Cuyahoga).
    prefix_loc = (t["branches"].groupBy(F.substring("branch_id", 1, 2).alias("prefix"))
                  .agg(F.collect_set("location").alias("locs"))
                  .filter(F.size("locs") == 1)
                  .select("prefix", F.col("locs")[0].alias("location")))
    for dim, (key, users) in refs.items():
        used = None
        for table, col in users:
            ids = t[table].select(F.col(col).alias(key)).dropna()
            used = ids if used is None else used.unionByName(ids)
        missing = used.distinct().join(t[dim].select(key), key, "left_anti")
        if dim == "branches":
            missing = (missing.withColumn("prefix", F.substring("branch_id", 1, 2))
                       .join(prefix_loc, "prefix", "left").drop("prefix"))
        missing = missing.withColumn("is_inferred", F.lit(True))
        t[dim] = t[dim].unionByName(missing, allowMissingColumns=True)


# --------------------------------------------------------------- entry points
def run_local(data_dir: str, out_dir: str) -> None:
    spark = SparkSession.builder.master("local[2]").appName("cc-local").getOrCreate()
    raw = {t: spark.read.csv(f"{data_dir}/{t}.csv", header=True, quote='"', escape='"')
           for t in TABLES}
    for name, df in transform(raw).items():
        df.write.mode("overwrite").parquet(f"{out_dir}/{name}")
        print(f"{name:22s} {df.count():6d} rows")
    spark.stop()


def run_glue() -> None:
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    opts = ["JOB_NAME", "DATABASE", "CURATED_PATH"]
    optional = [o for o in ("TABLE_PREFIX", "REDSHIFT_CONNECTION", "REDSHIFT_TMP_DIR") if f"--{o}" in sys.argv]
    args = getResolvedOptions(sys.argv, opts + optional)
    prefix = args.get("TABLE_PREFIX", "raw_")
    curated = args["CURATED_PATH"].rstrip("/") + "/"

    glue = GlueContext(SparkContext.getOrCreate())
    job = Job(glue)
    job.init(args["JOB_NAME"], args)

    raw = {t: glue.create_dynamic_frame.from_catalog(database=args["DATABASE"], table_name=f"{prefix}{t}").toDF()
           for t in TABLES}
    for name, df in transform(raw).items():
        path = f"{curated}{name}/"
        glue.purge_s3_path(path, {"retentionPeriod": 0})  # full refresh, like the local ETL
        sink = glue.getSink(connection_type="s3", path=path, enableUpdateCatalog=True,
                            updateBehavior="UPDATE_IN_DATABASE")
        sink.setFormat("glueparquet")
        sink.setCatalogInfo(catalogDatabase=args["DATABASE"], catalogTableName=f"curated_{name}")
        dyf = DynamicFrame.fromDF(df.coalesce(1), glue, name)  # tiny data: one file per table
        sink.writeFrame(dyf)

        if args.get("REDSHIFT_CONNECTION"):
            glue.write_dynamic_frame.from_jdbc_conf(
                frame=dyf,
                catalog_connection=args["REDSHIFT_CONNECTION"],
                connection_options={"dbtable": f"staging.{name}", "database": "dev",
                                    "preactions": f"TRUNCATE TABLE staging.{name};"},
                redshift_tmp_dir=args["REDSHIFT_TMP_DIR"],
            )
    job.commit()


if __name__ == "__main__":
    if "--local" in sys.argv:
        import argparse

        ap = argparse.ArgumentParser()
        ap.add_argument("--local", action="store_true")
        ap.add_argument("--data-dir", required=True)
        ap.add_argument("--out", required=True)
        a = ap.parse_args()
        run_local(a.data_dir, a.out)
    else:
        run_glue()
