-- =====================================================================
-- Step 1 in Redshift: make the empty tables
-- I ran this once in Redshift Query Editor v2.
--
-- I make two groups of tables (called schemas):
--   staging = an exact copy of the clean Parquet files from my Glue job
--   dw      = my data warehouse ("star schema"):
--             3 dimension tables that describe things (branches, doctors, patients)
--             5 fact tables that record events (appointments, bills, lab tests,
--             prescriptions, surgeries)
--
-- How I stored the tables so queries run fast:
--   * Redshift spreads data over several computers (nodes).
--   * Dimension tables are small, so DISTSTYLE ALL puts a full copy on every node.
--     Then joining to them never has to send data across the network.
--   * Fact tables use DISTKEY(patient_id), so all of one patient's rows sit on the
--     same node. SORTKEY keeps rows in date order, so asking about one day can skip
--     all the other days.
--   * PRIMARY KEY / REFERENCES are not enforced by Redshift, but they help it plan.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;

-- ---------------------------------------------------------------------
-- STAGING TABLES
-- Important: the columns must be in the SAME ORDER as in the Parquet files,
-- because COPY ... FORMAT AS PARQUET matches columns by position, not by name.
-- DROP TABLE IF EXISTS lets me run this script again without errors.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS staging.branches;
CREATE TABLE staging.branches (
    branch_id VARCHAR(10), location VARCHAR(100), ot_available BOOLEAN,
    inhouse_anesthetician BOOLEAN, num_operation_theatres INTEGER, inhouse_pharmacy BOOLEAN,
    inhouse_nutritionist BOOLEAN, inpatient_rooms INTEGER, luxury_suite_rooms BOOLEAN,
    prayer_room BOOLEAN, kids_play_area BOOLEAN, is_inferred BOOLEAN);

DROP TABLE IF EXISTS staging.doctors;
CREATE TABLE staging.doctors (
    doctor_id VARCHAR(12), doctor_name VARCHAR(120), specialization VARCHAR(100),
    qualification VARCHAR(50), surgery_experience INTEGER, practicing_branch_id VARCHAR(10),
    is_inferred BOOLEAN);

DROP TABLE IF EXISTS staging.doctor_branch_visits;
CREATE TABLE staging.doctor_branch_visits (doctor_id VARCHAR(12), branch_id VARCHAR(10));

DROP TABLE IF EXISTS staging.patients;
CREATE TABLE staging.patients (
    patient_id VARCHAR(12), registration_date DATE, first_consultation_date DATE,
    latest_consultation_date DATE, satisfaction_rating INTEGER, admitted BOOLEAN,
    surgery_underwent BOOLEAN, total_visits INTEGER, is_inferred BOOLEAN);

DROP TABLE IF EXISTS staging.appointments;
CREATE TABLE staging.appointments (
    appointment_id INTEGER, case_id BIGINT, patient_id VARCHAR(12), branch_id VARCHAR(10),
    consultation_date DATE, requested_doctor_id VARCHAR(12), consulted_doctor_id VARCHAR(12),
    visit_reason VARCHAR(100), diagnosis VARCHAR(100), prescribed_medication VARCHAR(100),
    followup_required BOOLEAN, nutritionist_recommended BOOLEAN);

DROP TABLE IF EXISTS staging.billing_claims;
CREATE TABLE staging.billing_claims (
    claim_id BIGINT, case_id BIGINT, patient_id VARCHAR(12), branch_id VARCHAR(10),
    insurance_provider VARCHAR(100), total_bill DECIMAL(12,2), amount_covered DECIMAL(12,2),
    out_of_pocket DECIMAL(12,2), claim_status VARCHAR(20));

DROP TABLE IF EXISTS staging.lab_reports;
CREATE TABLE staging.lab_reports (
    report_id BIGINT, case_id BIGINT, patient_id VARCHAR(12), branch_id VARCHAR(10),
    test_name VARCHAR(100), test_date DATE, result VARCHAR(20));

DROP TABLE IF EXISTS staging.prescriptions;
CREATE TABLE staging.prescriptions (
    prescription_id BIGINT, patient_id VARCHAR(12), doctor_id VARCHAR(12), medication VARCHAR(100),
    dosage VARCHAR(20), quantity INTEGER, pharmacy_available BOOLEAN, issued_date DATE);

DROP TABLE IF EXISTS staging.surgeries;
CREATE TABLE staging.surgeries (
    surgery_case_id BIGINT, patient_id VARCHAR(12), doctor_id VARCHAR(12), branch_id VARCHAR(10),
    surgery_type VARCHAR(100), surgery_date DATE, anesthesia_type VARCHAR(20), outcome VARCHAR(20),
    duration_hours DOUBLE PRECISION, recovery_days INTEGER);

-- ---------------------------------------------------------------------
-- WAREHOUSE TABLES (dw)
-- First delete the old ones (all at once), then make them again.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS dw.fact_appointment, dw.fact_billing_claim, dw.fact_lab_report,
                     dw.fact_prescription, dw.fact_surgery,
                     dw.dim_branch, dw.dim_doctor, dw.dim_patient;

-- Dimension tables: small, so a full copy goes on every node (DISTSTYLE ALL)
CREATE TABLE dw.dim_branch (
    branch_id VARCHAR(10) PRIMARY KEY, location VARCHAR(100), ot_available BOOLEAN,
    num_operation_theatres INTEGER, inpatient_rooms INTEGER, inhouse_pharmacy BOOLEAN,
    inhouse_nutritionist BOOLEAN, is_inferred BOOLEAN
) DISTSTYLE ALL;

CREATE TABLE dw.dim_doctor (
    doctor_id VARCHAR(12) PRIMARY KEY, doctor_name VARCHAR(120), specialization VARCHAR(100),
    qualification VARCHAR(50), surgery_experience INTEGER, practicing_branch_id VARCHAR(10),
    is_inferred BOOLEAN
) DISTSTYLE ALL;

CREATE TABLE dw.dim_patient (
    patient_id VARCHAR(12) PRIMARY KEY, registration_date DATE, first_consultation_date DATE,
    latest_consultation_date DATE, satisfaction_rating INTEGER, admitted BOOLEAN,
    surgery_underwent BOOLEAN, total_visits INTEGER, is_inferred BOOLEAN
) DISTSTYLE ALL;

-- Fact tables: spread by patient (DISTKEY) and kept in date order (SORTKEY)
CREATE TABLE dw.fact_appointment (
    appointment_id INTEGER PRIMARY KEY, case_id BIGINT,
    patient_id VARCHAR(12) REFERENCES dw.dim_patient(patient_id),
    branch_id VARCHAR(10) REFERENCES dw.dim_branch(branch_id),
    consultation_date DATE NOT NULL,
    requested_doctor_id VARCHAR(12), consulted_doctor_id VARCHAR(12) REFERENCES dw.dim_doctor(doctor_id),
    visit_reason VARCHAR(100), diagnosis VARCHAR(100), prescribed_medication VARCHAR(100),
    followup_required BOOLEAN, nutritionist_recommended BOOLEAN
) DISTKEY(patient_id) SORTKEY(consultation_date);

-- Bills have no date, so I sort them by status and insurer instead
CREATE TABLE dw.fact_billing_claim (
    claim_id BIGINT PRIMARY KEY, case_id BIGINT,
    patient_id VARCHAR(12) REFERENCES dw.dim_patient(patient_id),
    branch_id VARCHAR(10) REFERENCES dw.dim_branch(branch_id),
    insurance_provider VARCHAR(100), total_bill DECIMAL(12,2), amount_covered DECIMAL(12,2),
    out_of_pocket DECIMAL(12,2), claim_status VARCHAR(20)
) DISTKEY(patient_id) SORTKEY(claim_status, insurance_provider);

CREATE TABLE dw.fact_lab_report (
    report_id BIGINT PRIMARY KEY, case_id BIGINT,
    patient_id VARCHAR(12) REFERENCES dw.dim_patient(patient_id),
    branch_id VARCHAR(10) REFERENCES dw.dim_branch(branch_id),
    test_name VARCHAR(100), test_date DATE, result VARCHAR(20)
) DISTKEY(patient_id) SORTKEY(test_date);

CREATE TABLE dw.fact_prescription (
    prescription_id BIGINT PRIMARY KEY,
    patient_id VARCHAR(12) REFERENCES dw.dim_patient(patient_id),
    doctor_id VARCHAR(12) REFERENCES dw.dim_doctor(doctor_id),
    medication VARCHAR(100), dosage VARCHAR(20), quantity INTEGER, pharmacy_available BOOLEAN,
    issued_date DATE
) DISTKEY(patient_id) SORTKEY(issued_date);

CREATE TABLE dw.fact_surgery (
    surgery_case_id BIGINT PRIMARY KEY,
    patient_id VARCHAR(12) REFERENCES dw.dim_patient(patient_id),
    doctor_id VARCHAR(12) REFERENCES dw.dim_doctor(doctor_id),
    branch_id VARCHAR(10) REFERENCES dw.dim_branch(branch_id),
    surgery_type VARCHAR(100), surgery_date DATE, anesthesia_type VARCHAR(20), outcome VARCHAR(20),
    duration_hours DECIMAL(5,2), recovery_days INTEGER
) DISTKEY(patient_id) SORTKEY(surgery_date);
