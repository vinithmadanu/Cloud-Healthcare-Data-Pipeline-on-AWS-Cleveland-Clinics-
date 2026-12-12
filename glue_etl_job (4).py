"""
My AWS Glue cleaning job for the Cleveland Clinics project.

What this program does:
  1. Reads the 8 raw tables that my Glue crawler found (raw_appointments, raw_billing, ...).
  2. Cleans them: trims spaces, makes IDs capital letters, turns Yes/No into True/False
     and text dates (like 12/28/2023) into real dates.
  3. Removes rows that are missing important values, and removes duplicates.
  4. Adds "placeholder" rows (is_inferred = True) for patient, doctor and branch IDs that
     are used in one file but missing from the file that should list them.
  5. Saves 9 clean tables as Parquet files in the curated/ folder of my S3 bucket.

Settings I typed into the Glue console (job parameters):
  --DATABASE      cleveland_clinics      (the Glue database with my raw tables)
  --TABLE_PREFIX  raw_                   (the crawler put "raw_" in front of every table name)
  --CURATED_PATH  s3://s3-cleveland-clinics-data-2026/curated/

I can also test it on my laptop (needs pyspark and Java installed):
  python glue_etl_job.py --local --data-dir "/path/to/csv/files" --out /tmp/curated
"""
import re
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


# The 8 source tables (one CSV file each)
TABLE_NAMES = ["branches", "doctors", "patients", "appointments", "billing",
               "lab_reports", "prescriptions", "surgeries"]


# =====================================================================
# Small helper functions I use again and again
# =====================================================================

def clean_column_names(table):
    """Change headings like 'Out-of-Pocket Expenses' into 'out_of_pocket_expenses',
    trim spaces from every value, and turn empty text into a real blank (null)."""
    # Step 1: rename every column
    for old_name in table.columns:
        new_name = old_name.strip().lower()
        new_name = re.sub(r"[^0-9a-z]+", "_", new_name)   # anything not a letter/number becomes _
        new_name = new_name.strip("_")
        table = table.withColumnRenamed(old_name, new_name)

    # Step 2: trim every value and turn "" into null
    cleaned_columns = []
    for column_name in table.columns:
        value = F.trim(F.col(column_name).cast("string"))
        value = F.nullif(value, F.lit(""))
        cleaned_columns.append(value.alias(column_name))
    return table.select(cleaned_columns)


def yes_no_to_true_false(column_name):
    """'Yes', 'Y', 'True', '1' -> True.   'No', 'N', 'False', '0' -> False.   Anything else -> null."""
    value = F.lower(F.col(column_name))
    return (F.when(value.isin("yes", "y", "true", "1"), True)
             .when(value.isin("no", "n", "false", "0"), False))


def text_to_date(column_name):
    """Dates in the files look like 12/28/2023 (month/day/year)."""
    return F.to_date(F.col(column_name), "M/d/yyyy")


def capital_letters(column_name):
    """Make IDs upper case so 'cu01' and 'CU01' count as the same ID."""
    return F.upper(F.col(column_name))


def remove_duplicates(table, id_column, order_column):
    """Keep only ONE row for each ID (the one with the smallest order_column)."""
    window = Window.partitionBy(id_column).orderBy(F.col(order_column).cast("long"))
    table = table.withColumn("row_number", F.row_number().over(window))
    table = table.filter("row_number = 1")
    return table.drop("row_number")


def drop_rows_missing(table, required_columns):
    """Throw away rows where any of these important columns is blank."""
    return table.dropna(subset=required_columns)


# =====================================================================
# The main cleaning step: raw tables in, clean tables out
# =====================================================================

def clean_all_tables(raw_tables):
    # First tidy up the column names of every raw table
    raw = {}
    for name in raw_tables:
        raw[name] = clean_column_names(raw_tables[name])

    clean = {}   # the clean tables go in here

    # ---------- branches ----------
    branches = drop_rows_missing(raw["branches"], ["branch_id"])
    branches = remove_duplicates(branches, "branch_id", "sl_no")
    clean["branches"] = branches.select(
        capital_letters("branch_id").alias("branch_id"),
        F.col("location"),
        yes_no_to_true_false("ot_available").alias("ot_available"),
        yes_no_to_true_false("inhouse_anesthetician").alias("inhouse_anesthetician"),
        F.col("no_of_ots").cast("int").alias("num_operation_theatres"),
        yes_no_to_true_false("inhouse_pharmacy").alias("inhouse_pharmacy"),
        yes_no_to_true_false("inhouse_nutritionist").alias("inhouse_nutritionist"),
        F.col("inpatient_rooms").cast("int").alias("inpatient_rooms"),
        yes_no_to_true_false("luxury_suite_rooms").alias("luxury_suite_rooms"),
        yes_no_to_true_false("prayer_room").alias("prayer_room"),
        yes_no_to_true_false("kids_play_area").alias("kids_play_area"),
        F.lit(False).alias("is_inferred"),          # these are real branches, not placeholders
    )

    # ---------- doctors ----------
    doctors = drop_rows_missing(raw["doctors"], ["doctor_id"])
    doctors = remove_duplicates(doctors, "doctor_id", "sl_no")
    clean["doctors"] = doctors.select(
        capital_letters("doctor_id").alias("doctor_id"),
        F.col("doctor_name"),
        F.col("specialization"),
        F.col("qualification"),
        F.col("surgery_experience").cast("int").alias("surgery_experience"),
        capital_letters("practicing_branch").alias("practicing_branch_id"),
        F.lit(False).alias("is_inferred"),
    )

    # ---------- doctor_branch_visits ----------
    # The "Other Branches Visited" cell looks like "['FR33', 'MA60']".
    # The pattern [A-Z]{2}\d+ means "2 capital letters then some digits", so it finds
    # every branch ID (also ST100, the only one with 3 digits). explode() then makes
    # one row for each doctor + branch.
    visited_text = F.upper(F.coalesce(F.col("other_branches_visited"), F.lit("")))
    branch_ids_found = F.regexp_extract_all(visited_text, F.lit(r"([A-Z]{2}\d+)"), 1)
    doctor_branch_visits = doctors.select(
        capital_letters("doctor_id").alias("doctor_id"),
        F.explode(branch_ids_found).alias("branch_id"),
    )
    clean["doctor_branch_visits"] = doctor_branch_visits.dropDuplicates()

    # ---------- patients ----------
    patients = drop_rows_missing(raw["patients"], ["patient_id"])
    patients = remove_duplicates(patients, "patient_id", "sl_no")
    rating = F.col("overall_satisfaction_rating").cast("int")
    clean["patients"] = patients.select(
        capital_letters("patient_id").alias("patient_id"),
        text_to_date("date_of_registration").alias("registration_date"),
        text_to_date("date_of_first_consultation").alias("first_consultation_date"),
        text_to_date("date_of_latest_consultation").alias("latest_consultation_date"),
        F.when(rating.between(1, 5), rating).alias("satisfaction_rating"),   # keep only 1 to 5
        yes_no_to_true_false("admission").alias("admitted"),
        yes_no_to_true_false("surgery_underwent").alias("surgery_underwent"),
        F.col("total_number_of_visits").cast("int").alias("total_visits"),
        F.lit(False).alias("is_inferred"),
    )

    # ---------- appointments ----------
    # Serial No is the ID, because a few Case IDs appear twice.
    appointments = raw["appointments"].select(
        F.col("serial_no").cast("int").alias("appointment_id"),
        F.col("case_id").cast("long").alias("case_id"),
        capital_letters("patient_id").alias("patient_id"),
        capital_letters("branch_id").alias("branch_id"),
        text_to_date("date_of_consultation").alias("consultation_date"),
        capital_letters("requested_doctor_id").alias("requested_doctor_id"),
        capital_letters("consulted_doctor_id").alias("consulted_doctor_id"),
        F.col("reason_for_visit").alias("visit_reason"),
        F.col("diagnosis"),
        F.col("prescribed_medication"),
        yes_no_to_true_false("followup_required").alias("followup_required"),
        yes_no_to_true_false("nutritionist_recommended").alias("nutritionist_recommended"),
    )
    appointments = drop_rows_missing(appointments, ["appointment_id", "case_id", "patient_id",
                                                    "branch_id", "consultation_date"])
    clean["appointments"] = remove_duplicates(appointments, "appointment_id", "appointment_id")

    # ---------- billing ----------
    # Money is rounded to cents and stored as an exact decimal so totals add up exactly.
    def money(column_name):
        return F.round(F.col(column_name).cast("double"), 2).cast("decimal(12,2)")

    billing = raw["billing"].select(
        F.col("claim_id").cast("long").alias("claim_id"),
        F.col("case_id").cast("long").alias("case_id"),
        capital_letters("patient_id").alias("patient_id"),
        capital_letters("branch_id").alias("branch_id"),
        F.col("insurance_provider"),
        money("total_bill").alias("total_bill"),
        money("amount_covered").alias("amount_covered"),
        money("out_of_pocket_expenses").alias("out_of_pocket"),
        F.initcap("claim_status").alias("claim_status"),      # "approved" -> "Approved"
    )
    billing = drop_rows_missing(billing, ["claim_id", "case_id", "patient_id", "branch_id",
                                          "total_bill", "claim_status"])
    # no negative amounts
    billing = billing.filter((F.col("total_bill") >= 0) &
                             (F.col("amount_covered") >= 0) &
                             (F.col("out_of_pocket") >= 0))
    # only these three statuses are allowed
    billing = billing.filter(F.col("claim_status").isin("Approved", "Pending", "Rejected"))
    clean["billing_claims"] = remove_duplicates(billing, "claim_id", "claim_id")

    # ---------- lab_reports ----------
    lab_reports = raw["lab_reports"].select(
        F.col("report_id").cast("long").alias("report_id"),
        F.col("case_id").cast("long").alias("case_id"),
        capital_letters("patient_id").alias("patient_id"),
        capital_letters("branch_id").alias("branch_id"),
        F.col("test_name"),
        text_to_date("test_date").alias("test_date"),
        F.initcap("result").alias("result"),
    )
    lab_reports = drop_rows_missing(lab_reports, lab_reports.columns)   # every column must be filled
    lab_reports = lab_reports.filter(F.col("result").isin("Normal", "Abnormal"))
    clean["lab_reports"] = remove_duplicates(lab_reports, "report_id", "report_id")

    # ---------- prescriptions ----------
    quantity = F.col("quantity").cast("int")
    prescriptions = raw["prescriptions"].select(
        F.col("bill_id").cast("long").alias("prescription_id"),
        capital_letters("patient_id").alias("patient_id"),
        capital_letters("doctor_id").alias("doctor_id"),
        F.col("medication_name").alias("medication"),
        F.regexp_replace(F.lower("dosage"), " ", "").alias("dosage"),   # "25 MG" -> "25mg"
        F.when(quantity > 0, quantity).alias("quantity"),                # 0 or less -> blank
        yes_no_to_true_false("pharmacy_availability").alias("pharmacy_available"),
        text_to_date("issued_date").alias("issued_date"),
    )
    prescriptions = drop_rows_missing(prescriptions, ["prescription_id", "patient_id", "doctor_id",
                                                      "medication", "issued_date"])
    clean["prescriptions"] = remove_duplicates(prescriptions, "prescription_id", "prescription_id")

    # ---------- surgeries ----------
    surgeries = raw["surgeries"].select(
        F.col("case_id").cast("long").alias("surgery_case_id"),
        capital_letters("patient_id").alias("patient_id"),
        capital_letters("doctor_id").alias("doctor_id"),
        capital_letters("branch_id").alias("branch_id"),
        F.col("surgery_type"),
        text_to_date("surgery_date").alias("surgery_date"),
        F.initcap("anesthesia_type").alias("anesthesia_type"),
        F.initcap("surgery_outcome").alias("outcome"),
        F.col("surgery_duration_hours").cast("double").alias("duration_hours"),
        F.col("recovery_period_days").cast("int").alias("recovery_days"),
    )
    surgeries = drop_rows_missing(surgeries, ["surgery_case_id", "patient_id", "doctor_id",
                                              "branch_id", "surgery_type", "surgery_date"])
    clean["surgeries"] = remove_duplicates(surgeries, "surgery_case_id", "surgery_case_id")

    # Finally, add placeholder rows for IDs that are missing
    add_placeholder_rows(clean)
    return clean


# =====================================================================
# Placeholder rows for missing IDs
# =====================================================================

def add_placeholder_rows(clean):
    """Almost none of the patient, doctor and branch IDs in the event files exist in
    patients.csv, doctors.csv or branches.csv. Instead of deleting those rows, I add each
    missing ID to its table as a placeholder row with is_inferred = True."""

    # For each main table: its ID column, and every (table, column) that uses that ID
    where_ids_are_used = {
        "branches": ("branch_id", [("doctors", "practicing_branch_id"),
                                   ("doctor_branch_visits", "branch_id"),
                                   ("appointments", "branch_id"),
                                   ("billing_claims", "branch_id"),
                                   ("lab_reports", "branch_id"),
                                   ("surgeries", "branch_id")]),
        "doctors": ("doctor_id", [("appointments", "requested_doctor_id"),
                                  ("appointments", "consulted_doctor_id"),
                                  ("prescriptions", "doctor_id"),
                                  ("surgeries", "doctor_id")]),
        "patients": ("patient_id", [("appointments", "patient_id"),
                                    ("billing_claims", "patient_id"),
                                    ("lab_reports", "patient_id"),
                                    ("prescriptions", "patient_id"),
                                    ("surgeries", "patient_id")]),
    }

    # For branches I can guess the location from the first 2 letters of the ID,
    # but only when those 2 letters always mean the same place (CU = Cuyahoga).
    prefix_to_location = (
        clean["branches"]
        .groupBy(F.substring("branch_id", 1, 2).alias("prefix"))
        .agg(F.collect_set("location").alias("locations"))
        .filter(F.size("locations") == 1)
        .select("prefix", F.col("locations")[0].alias("location"))
    )

    for main_table, (id_column, used_in) in where_ids_are_used.items():
        # 1. Collect every ID that is used anywhere
        all_used_ids = None
        for table_name, column_name in used_in:
            ids = clean[table_name].select(F.col(column_name).alias(id_column)).dropna()
            if all_used_ids is None:
                all_used_ids = ids
            else:
                all_used_ids = all_used_ids.unionByName(ids)

        # 2. Keep only the IDs that are NOT in the main table ("left_anti" = no match)
        known_ids = clean[main_table].select(id_column)
        missing_ids = all_used_ids.distinct().join(known_ids, id_column, "left_anti")

        # 3. For branches, fill in the location when we can
        if main_table == "branches":
            missing_ids = missing_ids.withColumn("prefix", F.substring("branch_id", 1, 2))
            missing_ids = missing_ids.join(prefix_to_location, "prefix", "left").drop("prefix")

        # 4. Mark them as placeholders and add them to the main table
        missing_ids = missing_ids.withColumn("is_inferred", F.lit(True))
        clean[main_table] = clean[main_table].unionByName(missing_ids, allowMissingColumns=True)


# =====================================================================
# Running the job
# =====================================================================

def run_on_my_laptop(data_folder, output_folder):
    """Test run: read the CSV files from a folder and write Parquet to another folder."""
    spark = SparkSession.builder.master("local[2]").appName("cc-local").getOrCreate()
    raw_tables = {}
    for name in TABLE_NAMES:
        raw_tables[name] = spark.read.csv(f"{data_folder}/{name}.csv", header=True, quote='"', escape='"')

    clean_tables = clean_all_tables(raw_tables)
    for name, table in clean_tables.items():
        table.write.mode("overwrite").parquet(f"{output_folder}/{name}")
        print(f"{name:22s} {table.count():6d} rows")
    spark.stop()


def run_in_aws_glue():
    """The real run inside AWS Glue."""
    from awsglue.context import GlueContext
    from awsglue.dynamicframe import DynamicFrame
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    # Read the job parameters I set in the Glue console
    required_settings = ["JOB_NAME", "DATABASE", "CURATED_PATH"]
    optional_settings = []
    for setting in ["TABLE_PREFIX", "REDSHIFT_CONNECTION", "REDSHIFT_TMP_DIR"]:
        if f"--{setting}" in sys.argv:
            optional_settings.append(setting)
    settings = getResolvedOptions(sys.argv, required_settings + optional_settings)

    table_prefix = settings.get("TABLE_PREFIX", "raw_")
    curated_folder = settings["CURATED_PATH"].rstrip("/") + "/"

    glue = GlueContext(SparkContext.getOrCreate())
    job = Job(glue)
    job.init(settings["JOB_NAME"], settings)

    # Read each raw table from the Glue Data Catalog
    raw_tables = {}
    for name in TABLE_NAMES:
        catalog_table = glue.create_dynamic_frame.from_catalog(
            database=settings["DATABASE"], table_name=f"{table_prefix}{name}")
        raw_tables[name] = catalog_table.toDF()

    clean_tables = clean_all_tables(raw_tables)

    for name, table in clean_tables.items():
        folder = f"{curated_folder}{name}/"

        # Empty the old folder first, so every run starts fresh
        glue.purge_s3_path(folder, {"retentionPeriod": 0})

        # Save as Parquet and add/update the table "curated_<name>" in the Data Catalog
        writer = glue.getSink(connection_type="s3", path=folder, enableUpdateCatalog=True,
                              updateBehavior="UPDATE_IN_DATABASE")
        writer.setFormat("glueparquet")
        writer.setCatalogInfo(catalogDatabase=settings["DATABASE"], catalogTableName=f"curated_{name}")
        data = DynamicFrame.fromDF(table.coalesce(1), glue, name)   # small data: 1 file per table
        writer.writeFrame(data)

        # Optional (I did not use this): load straight into Redshift as well
        if settings.get("REDSHIFT_CONNECTION"):
            glue.write_dynamic_frame.from_jdbc_conf(
                frame=data,
                catalog_connection=settings["REDSHIFT_CONNECTION"],
                connection_options={"dbtable": f"staging.{name}", "database": "dev",
                                    "preactions": f"TRUNCATE TABLE staging.{name};"},
                redshift_tmp_dir=settings["REDSHIFT_TMP_DIR"],
            )
    job.commit()


# This decides which way to run: "--local" on my laptop, otherwise in AWS Glue.
if __name__ == "__main__":
    if "--local" in sys.argv:
        import argparse
        parser = argparse.ArgumentParser()
        parser.add_argument("--local", action="store_true")
        parser.add_argument("--data-dir", required=True)
        parser.add_argument("--out", required=True)
        args = parser.parse_args()
        run_on_my_laptop(args.data_dir, args.out)
    else:
        run_in_aws_glue()
