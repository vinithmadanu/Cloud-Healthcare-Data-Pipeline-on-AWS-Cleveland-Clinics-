-- =====================================================================
-- Step 2 in Redshift: load the clean data and check nothing was lost
-- I ran this in Redshift Query Editor v2 after making the tables.
-- =====================================================================

-- ---------------------------------------------------------------------
-- Part 1: copy each clean Parquet folder from S3 into its staging table
--   TRUNCATE  = empty the table first
--   COPY      = read every file in that S3 folder into the table
--   IAM_ROLE default = use the warehouse's own permission to read S3
--                      (so no password is written in this script)
-- ---------------------------------------------------------------------
TRUNCATE staging.branches;
COPY staging.branches             FROM 's3://s3-cleveland-clinics-data-2026/curated/branches/'             IAM_ROLE default FORMAT AS PARQUET;

TRUNCATE staging.doctors;
COPY staging.doctors              FROM 's3://s3-cleveland-clinics-data-2026/curated/doctors/'              IAM_ROLE default FORMAT AS PARQUET;

TRUNCATE staging.doctor_branch_visits;
COPY staging.doctor_branch_visits FROM 's3://s3-cleveland-clinics-data-2026/curated/doctor_branch_visits/' IAM_ROLE default FORMAT AS PARQUET;

TRUNCATE staging.patients;
COPY staging.patients             FROM 's3://s3-cleveland-clinics-data-2026/curated/patients/'             IAM_ROLE default FORMAT AS PARQUET;

TRUNCATE staging.appointments;
COPY staging.appointments         FROM 's3://s3-cleveland-clinics-data-2026/curated/appointments/'         IAM_ROLE default FORMAT AS PARQUET;

TRUNCATE staging.billing_claims;
COPY staging.billing_claims       FROM 's3://s3-cleveland-clinics-data-2026/curated/billing_claims/'       IAM_ROLE default FORMAT AS PARQUET;

TRUNCATE staging.lab_reports;
COPY staging.lab_reports          FROM 's3://s3-cleveland-clinics-data-2026/curated/lab_reports/'          IAM_ROLE default FORMAT AS PARQUET;

TRUNCATE staging.prescriptions;
COPY staging.prescriptions        FROM 's3://s3-cleveland-clinics-data-2026/curated/prescriptions/'        IAM_ROLE default FORMAT AS PARQUET;

TRUNCATE staging.surgeries;
COPY staging.surgeries            FROM 's3://s3-cleveland-clinics-data-2026/curated/surgeries/'            IAM_ROLE default FORMAT AS PARQUET;

-- If a count looks wrong later, this shows what went wrong with COPY:
--   SELECT * FROM sys_load_error_detail ORDER BY start_time DESC LIMIT 20;

-- ---------------------------------------------------------------------
-- Part 2: fill the warehouse from staging, all in one go
-- BEGIN ... COMMIT is a "transaction": either everything works or nothing changes,
-- so the warehouse can never be left half-loaded.
-- I use DELETE (not TRUNCATE) here because in Redshift TRUNCATE would end the
-- transaction early.
-- ---------------------------------------------------------------------
BEGIN;

-- empty the warehouse tables
DELETE FROM dw.fact_appointment;
DELETE FROM dw.fact_billing_claim;
DELETE FROM dw.fact_lab_report;
DELETE FROM dw.fact_prescription;
DELETE FROM dw.fact_surgery;
DELETE FROM dw.dim_branch;
DELETE FROM dw.dim_doctor;
DELETE FROM dw.dim_patient;

-- dim_branch only needs some of the branch columns
INSERT INTO dw.dim_branch
SELECT branch_id, location, ot_available, num_operation_theatres, inpatient_rooms,
       inhouse_pharmacy, inhouse_nutritionist, is_inferred
FROM staging.branches;

-- the other tables take every column (SELECT *)
INSERT INTO dw.dim_doctor         SELECT * FROM staging.doctors;
INSERT INTO dw.dim_patient        SELECT * FROM staging.patients;
INSERT INTO dw.fact_appointment   SELECT * FROM staging.appointments;
INSERT INTO dw.fact_billing_claim SELECT * FROM staging.billing_claims;
INSERT INTO dw.fact_lab_report    SELECT * FROM staging.lab_reports;
INSERT INTO dw.fact_prescription  SELECT * FROM staging.prescriptions;
INSERT INTO dw.fact_surgery       SELECT * FROM staging.surgeries;

COMMIT;

-- ---------------------------------------------------------------------
-- Part 3: ANALYZE updates Redshift's notes about the data so it plans queries well
-- ---------------------------------------------------------------------
ANALYZE dw.fact_appointment;
ANALYZE dw.fact_billing_claim;
ANALYZE dw.fact_lab_report;
ANALYZE dw.fact_prescription;
ANALYZE dw.fact_surgery;

-- ---------------------------------------------------------------------
-- Part 4: count the rows in each fact table (UNION ALL stacks the answers together)
-- I got 12000, 5000, 7500, 9000, 1500 = the same as the original files.
-- ---------------------------------------------------------------------
SELECT 'fact_appointment' AS t, COUNT(*) FROM dw.fact_appointment UNION ALL
SELECT 'fact_billing_claim', COUNT(*) FROM dw.fact_billing_claim UNION ALL
SELECT 'fact_lab_report',    COUNT(*) FROM dw.fact_lab_report    UNION ALL
SELECT 'fact_prescription',  COUNT(*) FROM dw.fact_prescription  UNION ALL
SELECT 'fact_surgery',       COUNT(*) FROM dw.fact_surgery;
-- Expected: 12000, 5000, 7500, 9000, 1500
