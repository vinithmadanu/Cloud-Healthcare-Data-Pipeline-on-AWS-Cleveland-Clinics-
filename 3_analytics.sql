-- Analytical queries for the Redshift warehouse (dw schema).

-- 1. Daily report: visits, unique patients and top diagnosis for one day
SELECT consultation_date,
       COUNT(*)                   AS visits,
       COUNT(DISTINCT patient_id) AS unique_patients
FROM dw.fact_appointment
WHERE consultation_date = '2023-12-28'
GROUP BY 1;

-- 2. Monthly visits with 3-month moving average and year-over-year change
WITH monthly AS (
    SELECT DATE_TRUNC('month', consultation_date) AS month, COUNT(*) AS visits
    FROM dw.fact_appointment GROUP BY 1
)
SELECT month, visits,
       ROUND(AVG(visits) OVER (ORDER BY month ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1) AS moving_avg_3m,
       visits - LAG(visits, 12) OVER (ORDER BY month) AS yoy_change
FROM monthly ORDER BY month;

-- 3. Diagnosis mix by location and its share of each location's visits
SELECT COALESCE(b.location, 'Unknown') AS location, a.diagnosis, COUNT(*) AS cases,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY COALESCE(b.location, 'Unknown')), 1) AS pct_of_location
FROM dw.fact_appointment a
JOIN dw.dim_branch b ON b.branch_id = a.branch_id
GROUP BY 1, 2
QUALIFY RANK() OVER (PARTITION BY COALESCE(b.location, 'Unknown') ORDER BY COUNT(*) DESC) <= 3
ORDER BY 1, cases DESC;

-- 4. Revenue distribution per insurer: median and 90th percentile bill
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

-- 5. Surgeon league table: success rate with a minimum volume (inferred doctors have no name)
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

-- 6. Surgery outcomes by type and anesthesia, with duration stats
SELECT surgery_type, anesthesia_type, COUNT(*) AS n,
       ROUND(100.0 * SUM(CASE WHEN outcome = 'Complications' THEN 1 ELSE 0 END) / COUNT(*), 1) AS complication_pct,
       ROUND(AVG(duration_hours), 1) AS avg_hours,
       MEDIAN(recovery_days) AS median_recovery_days
FROM dw.fact_surgery
GROUP BY 1, 2
ORDER BY 1, 2;

-- 7. Patient journeys: patients with both lab work and surgery, and the gap in days
--    (fact-to-fact join on patient_id is co-located thanks to DISTKEY(patient_id))
SELECT l.patient_id,
       MIN(l.test_date)    AS first_lab,
       MIN(s.surgery_date) AS first_surgery,
       DATEDIFF(day, MIN(l.test_date), MIN(s.surgery_date)) AS days_lab_to_surgery
FROM dw.fact_lab_report l
JOIN dw.fact_surgery s ON s.patient_id = l.patient_id
GROUP BY l.patient_id
ORDER BY days_lab_to_surgery
LIMIT 50;

-- 8. Abnormal lab rate by test, year and quarter (pivot-style)
SELECT test_name,
       EXTRACT(year FROM test_date) AS yr,
       ROUND(100.0 * SUM(CASE WHEN result = 'Abnormal' AND EXTRACT(qtr FROM test_date) = 1 THEN 1 END)::float
             / NULLIF(SUM(CASE WHEN EXTRACT(qtr FROM test_date) = 1 THEN 1 END), 0), 1) AS q1_abnormal_pct,
       ROUND(100.0 * SUM(CASE WHEN result = 'Abnormal' AND EXTRACT(qtr FROM test_date) = 4 THEN 1 END)::float
             / NULLIF(SUM(CASE WHEN EXTRACT(qtr FROM test_date) = 4 THEN 1 END), 0), 1) AS q4_abnormal_pct
FROM dw.fact_lab_report
GROUP BY 1, 2
ORDER BY 1, 2;

-- 9. Check that the planner uses the dist/sort design: look for DS_DIST_NONE / DS_DIST_ALL_NONE
EXPLAIN
SELECT b.location, COUNT(*)
FROM dw.fact_appointment a JOIN dw.dim_branch b ON b.branch_id = a.branch_id
WHERE a.consultation_date BETWEEN '2023-12-01' AND '2023-12-31'
GROUP BY b.location;
