-- =====================================================================
-- Step 3 in Redshift: my nine analysis questions
-- Each query answers one question about the hospital data.
-- (GROUP BY 1, 2 means "group by the 1st and 2nd column in the SELECT list".)
-- =====================================================================


-- ---------------------------------------------------------------------
-- 1. How many visits and different patients were there on 28 December 2023?
--    (My answer: 9 visits from 9 patients.)
-- ---------------------------------------------------------------------
SELECT consultation_date,
       COUNT(*)                   AS visits,
       COUNT(DISTINCT patient_id) AS unique_patients
FROM dw.fact_appointment
WHERE consultation_date = '2023-12-28'
GROUP BY 1;


-- ---------------------------------------------------------------------
-- 2. How do visits change month by month?
--    First count visits per month (WITH monthly ...). Then for each month:
--    - moving_avg_3m = average of this month and the 2 before it (smooths out spikes)
--    - yoy_change    = difference from the same month last year (LAG looks 12 rows back)
-- ---------------------------------------------------------------------
WITH monthly AS (
    SELECT DATE_TRUNC('month', consultation_date) AS month, COUNT(*) AS visits
    FROM dw.fact_appointment GROUP BY 1
)
SELECT month, visits,
       ROUND(AVG(visits) OVER (ORDER BY month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1) AS moving_avg_3m,
       visits - LAG(visits, 12) OVER (ORDER BY month) AS yoy_change
FROM monthly ORDER BY month;


-- ---------------------------------------------------------------------
-- 3. What are the top 3 diagnoses at each location?
--    Join appointments to branches to get the location, count cases, and work out
--    each diagnosis's % of that location's visits. QUALIFY keeps only the top 3.
-- ---------------------------------------------------------------------
SELECT COALESCE(b.location, 'Unknown') AS location, a.diagnosis, COUNT(*) AS cases,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY COALESCE(b.location, 'Unknown')), 1) AS pct_of_location
FROM dw.fact_appointment a
JOIN dw.dim_branch b ON b.branch_id = a.branch_id
GROUP BY 1, 2
QUALIFY RANK() OVER (PARTITION BY COALESCE(b.location, 'Unknown') ORDER BY COUNT(*) DESC) <= 3
ORDER BY 1, cases DESC;


-- ---------------------------------------------------------------------
-- 4. How do bills compare between insurance companies?
--    median_bill = middle bill (half are lower), p90_bill = 90% of bills are lower,
--    pct_value_rejected = how much of the billed money was rejected.
-- ---------------------------------------------------------------------
SELECT insurance_provider,
       COUNT(*)                                                       AS claims,
       SUM(total_bill)                                                AS billed,
       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY total_bill)        AS median_bill,
       PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY total_bill)        AS p90_bill,
       ROUND(100.0 * SUM(CASE WHEN claim_status = 'Rejected' THEN total_bill END) / SUM(total_bill), 1)
                                                                      AS pct_value_rejected
FROM dw.fact_billing_claim
GROUP BY insurance_provider
ORDER BY billed DESC;


-- ---------------------------------------------------------------------
-- 5. Which surgeons have the best success rate? (only doctors with 5+ surgeries)
--    Doctors whose ID is not in doctors.csv are placeholders with no name.
-- ---------------------------------------------------------------------
SELECT s.doctor_id, COALESCE(d.doctor_name, '(not in doctors.csv)') AS doctor,
       COUNT(*) AS surgeries,
       ROUND(100.0 * SUM(CASE WHEN s.outcome = 'Successful' THEN 1 ELSE 0 END) / COUNT(*), 1) AS success_pct,
       ROUND(AVG(s.recovery_days), 1) AS avg_recovery_days
FROM dw.fact_surgery s
JOIN dw.dim_doctor d ON d.doctor_id = s.doctor_id
GROUP BY 1, 2
HAVING COUNT(*) >= 5
ORDER BY success_pct DESC, surgeries DESC
LIMIT 20;


-- ---------------------------------------------------------------------
-- 6. How do results differ by surgery type and anesthesia type?
-- ---------------------------------------------------------------------
SELECT surgery_type, anesthesia_type, COUNT(*) AS n,
       ROUND(100.0 * SUM(CASE WHEN outcome = 'Complications' THEN 1 ELSE 0 END) / COUNT(*), 1) AS complication_pct,
       ROUND(AVG(duration_hours), 1) AS avg_hours,
       MEDIAN(recovery_days) AS median_recovery_days
FROM dw.fact_surgery
GROUP BY 1, 2
ORDER BY 1, 2;


-- ---------------------------------------------------------------------
-- 7. How many days between a patient's first lab test and first surgery?
--    (A negative number means the surgery came first.)
--    This join is fast because both tables are spread by patient_id (DISTKEY).
-- ---------------------------------------------------------------------
SELECT l.patient_id,
       MIN(l.test_date)    AS first_lab,
       MIN(s.surgery_date) AS first_surgery,
       DATEDIFF(day, MIN(l.test_date), MIN(s.surgery_date)) AS days_lab_to_surgery
FROM dw.fact_lab_report l
JOIN dw.fact_surgery s ON s.patient_id = l.patient_id
GROUP BY l.patient_id
ORDER BY days_lab_to_surgery
LIMIT 50;


-- ---------------------------------------------------------------------
-- 8. What % of lab results are abnormal, in the 1st quarter vs the 4th quarter of each year?
--    NULLIF(..., 0) stops it dividing by zero if a quarter had no tests.
-- ---------------------------------------------------------------------
SELECT test_name,
       EXTRACT(year FROM test_date) AS yr,
       ROUND(100.0 * SUM(CASE WHEN result = 'Abnormal' AND EXTRACT(qtr FROM test_date) = 1 THEN 1 END)::float
             / NULLIF(SUM(CASE WHEN EXTRACT(qtr FROM test_date) = 1 THEN 1 END), 0), 1) AS q1_abnormal_pct,
       ROUND(100.0 * SUM(CASE WHEN result = 'Abnormal' AND EXTRACT(qtr FROM test_date) = 4 THEN 1 END)::float
             / NULLIF(SUM(CASE WHEN EXTRACT(qtr FROM test_date) = 4 THEN 1 END), 0), 1) AS q4_abnormal_pct
FROM dw.fact_lab_report
GROUP BY 1, 2
ORDER BY 1, 2;


-- ---------------------------------------------------------------------
-- 9. Is my table design working?
--    EXPLAIN does not run the query, it shows Redshift's plan. DS_DIST_ALL_NONE or
--    DS_DIST_NONE in the plan means no data had to be moved between nodes.
-- ---------------------------------------------------------------------
EXPLAIN
SELECT b.location, COUNT(*)
FROM dw.fact_appointment a JOIN dw.dim_branch b ON b.branch_id = a.branch_id
WHERE a.consultation_date BETWEEN '2023-12-01' AND '2023-12-31'
GROUP BY b.location;
