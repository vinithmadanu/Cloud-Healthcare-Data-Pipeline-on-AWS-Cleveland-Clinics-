-- Load the curated Parquet files written by the Glue job into Redshift, then build
-- the warehouse tables. Replace <BUCKET> and <ROLE_ARN> (deploy_redshift.sh prints both).
-- If you ran the Glue job with --REDSHIFT_CONNECTION, staging is already filled: skip the COPYs.

TRUNCATE staging.branches;             COPY staging.branches             FROM 's3://<BUCKET>/curated/branches/'             IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;
TRUNCATE staging.doctors;              COPY staging.doctors              FROM 's3://<BUCKET>/curated/doctors/'              IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;
TRUNCATE staging.doctor_branch_visits; COPY staging.doctor_branch_visits FROM 's3://<BUCKET>/curated/doctor_branch_visits/' IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;
TRUNCATE staging.patients;             COPY staging.patients             FROM 's3://<BUCKET>/curated/patients/'             IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;
TRUNCATE staging.appointments;         COPY staging.appointments         FROM 's3://<BUCKET>/curated/appointments/'         IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;
TRUNCATE staging.billing_claims;       COPY staging.billing_claims       FROM 's3://<BUCKET>/curated/billing_claims/'       IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;
TRUNCATE staging.lab_reports;          COPY staging.lab_reports          FROM 's3://<BUCKET>/curated/lab_reports/'          IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;
TRUNCATE staging.prescriptions;        COPY staging.prescriptions        FROM 's3://<BUCKET>/curated/prescriptions/'        IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;
TRUNCATE staging.surgeries;            COPY staging.surgeries            FROM 's3://<BUCKET>/curated/surgeries/'            IAM_ROLE '<ROLE_ARN>' FORMAT AS PARQUET;

-- Check COPY errors if any count looks wrong:
--   SELECT * FROM sys_load_error_detail ORDER BY start_time DESC LIMIT 20;

-- Rebuild the warehouse in one transaction (TRUNCATE commits implicitly in Redshift, so use DELETE).
BEGIN;
DELETE FROM dw.fact_appointment;  DELETE FROM dw.fact_billing_claim; DELETE FROM dw.fact_lab_report;
DELETE FROM dw.fact_prescription; DELETE FROM dw.fact_surgery;
DELETE FROM dw.dim_branch;        DELETE FROM dw.dim_doctor;         DELETE FROM dw.dim_patient;

INSERT INTO dw.dim_branch
SELECT branch_id, location, ot_available, num_operation_theatres, inpatient_rooms,
       inhouse_pharmacy, inhouse_nutritionist, is_inferred
FROM staging.branches;
INSERT INTO dw.dim_doctor  SELECT * FROM staging.doctors;
INSERT INTO dw.dim_patient SELECT * FROM staging.patients;
INSERT INTO dw.fact_appointment   SELECT * FROM staging.appointments;
INSERT INTO dw.fact_billing_claim SELECT * FROM staging.billing_claims;
INSERT INTO dw.fact_lab_report    SELECT * FROM staging.lab_reports;
INSERT INTO dw.fact_prescription  SELECT * FROM staging.prescriptions;
INSERT INTO dw.fact_surgery       SELECT * FROM staging.surgeries;
COMMIT;

ANALYZE dw.fact_appointment; ANALYZE dw.fact_billing_claim; ANALYZE dw.fact_lab_report;
ANALYZE dw.fact_prescription; ANALYZE dw.fact_surgery;

SELECT 'fact_appointment' AS t, COUNT(*) FROM dw.fact_appointment UNION ALL
SELECT 'fact_billing_claim', COUNT(*) FROM dw.fact_billing_claim UNION ALL
SELECT 'fact_lab_report',    COUNT(*) FROM dw.fact_lab_report    UNION ALL
SELECT 'fact_prescription',  COUNT(*) FROM dw.fact_prescription  UNION ALL
SELECT 'fact_surgery',       COUNT(*) FROM dw.fact_surgery;
-- Expected: 12000, 5000, 7500, 9000, 1500
