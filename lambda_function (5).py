"""
My AWS Lambda function: cc-daily-report

Every day at 9 AM (Chicago time) my EventBridge schedule starts this function.
It asks Amazon Athena some questions about the clean data that my Glue job made,
then saves two files in my S3 bucket:
    reports/<date>/daily_report.html   (a web page I can open)
    reports/<date>/daily_report.json   (the same numbers as data)

Settings (environment variables) I set in the Lambda console:
    REPORT_BUCKET     s3-cleveland-clinics-data-2026   (where to save the report)
    ATHENA_WORKGROUP  cleveland-clinics                (Athena workgroup to use)
    REPORT_DATE_MODE  latest                           ("latest" = newest day in the data,
                                                        "yesterday" = the normal default)
Optional settings I did not use:
    ATHENA_DATABASE   (default cleveland_clinics)
    REPORT_PREFIX     (default reports/)
    SNS_TOPIC_ARN     (if set, it also emails a short summary)

To test a specific day, I can send this test event: {"report_date": "2023-12-28"}
It only uses boto3, which Lambda already has, so nothing extra needs installing.
"""
import html
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

import boto3

# Connections to the AWS services I use
athena = boto3.client("athena")
s3 = boto3.client("s3")

# Read my settings (the second value is used if the setting is missing)
DATABASE = os.environ.get("ATHENA_DATABASE", "cleveland_clinics")
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "cleveland-clinics")
BUCKET = os.environ.get("REPORT_BUCKET", "")
REPORT_FOLDER = os.environ.get("REPORT_PREFIX", "reports/")


# =====================================================================
# Ask Athena one question (SQL) and get the answer back as a list of rows
# =====================================================================
def ask_athena(sql, max_seconds_to_wait=60):
    # 1. Send the question
    response = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": DATABASE},
        WorkGroup=WORKGROUP,
    )
    query_id = response["QueryExecutionId"]

    # 2. Check every second until Athena is done (or give up after 60 seconds)
    give_up_time = time.time() + max_seconds_to_wait
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        if time.time() > give_up_time:
            athena.stop_query_execution(QueryExecutionId=query_id)
            raise TimeoutError(f"Athena query {query_id} timed out")
        time.sleep(1)

    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"Athena query failed: {status.get('StateChangeReason')}\n{sql}")

    # 3. Read the answer. Athena sends at most 1000 rows at a time, so I keep asking
    #    for the next page until there are no more. The first row is the column names.
    rows = []
    column_names = None
    next_page = None
    while True:
        request = {"QueryExecutionId": query_id, "MaxResults": 1000}
        if next_page:
            request["NextToken"] = next_page
        page = athena.get_query_results(**request)

        for row in page["ResultSet"]["Rows"]:
            values = []
            for cell in row["Data"]:
                values.append(cell.get("VarCharValue"))
            if column_names is None:
                column_names = values                      # first row = headings
            else:
                rows.append(dict(zip(column_names, values)))   # e.g. {"visits": "9"}

        next_page = page.get("NextToken")
        if not next_page:
            return rows


# =====================================================================
# Decide which day the report is for
# =====================================================================
def pick_report_date(event):
    # A test event can ask for a specific day
    if event.get("report_date"):
        return date.fromisoformat(event["report_date"])     # this also checks the date is valid

    # "latest" = the newest day that has appointments (my data ends on 2023-12-28)
    if os.environ.get("REPORT_DATE_MODE", "yesterday") == "latest":
        answer = ask_athena("SELECT CAST(MAX(consultation_date) AS varchar) AS d FROM curated_appointments")
        return date.fromisoformat(answer[0]["d"])

    # Otherwise: yesterday
    return datetime.now(timezone.utc).date() - timedelta(days=1)


# =====================================================================
# Ask all the report questions and collect the answers
# =====================================================================
def build_report(report_date):
    # The date goes into the SQL only after Python has checked it is a real date,
    # so nothing harmful can sneak into the query.
    day = f"DATE '{report_date.isoformat()}'"
    start_of_30_days = f"DATE '{(report_date - timedelta(days=29)).isoformat()}'"

    report = {}
    report["report_date"] = report_date.isoformat()
    report["generated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")

    # Visits on the day
    report["visits"] = ask_athena(f"""
            SELECT COUNT(*) AS visits, COUNT(DISTINCT patient_id) AS unique_patients,
                   COUNT_IF(followup_required) AS followups_required,
                   COUNT_IF(nutritionist_recommended) AS nutritionist_referrals
            FROM curated_appointments WHERE consultation_date = {day}""")[0]

    # Visits on the day, by location
    report["visits_by_location"] = ask_athena(f"""
            SELECT COALESCE(b.location, 'Unknown') AS location, COUNT(*) AS visits
            FROM curated_appointments a LEFT JOIN curated_branches b ON a.branch_id = b.branch_id
            WHERE a.consultation_date = {day}
            GROUP BY 1 ORDER BY 2 DESC""")

    # Visits per day for the last 30 days
    report["visits_trend_30d"] = ask_athena(f"""
            SELECT CAST(consultation_date AS varchar) AS day, COUNT(*) AS visits
            FROM curated_appointments WHERE consultation_date BETWEEN {start_of_30_days} AND {day}
            GROUP BY 1 ORDER BY 1""")

    # Most common diagnoses on the day
    report["top_diagnoses_day"] = ask_athena(f"""
            SELECT diagnosis, COUNT(*) AS cases FROM curated_appointments
            WHERE consultation_date = {day} GROUP BY 1 ORDER BY 2 DESC LIMIT 10""")

    # Most common diagnoses over 30 days, with their share in %
    report["top_diagnoses_30d"] = ask_athena(f"""
            SELECT diagnosis, COUNT(*) AS cases,
                   ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS share_pct
            FROM curated_appointments WHERE consultation_date BETWEEN {start_of_30_days} AND {day}
            GROUP BY 1 ORDER BY 2 DESC LIMIT 10""")

    # Revenue totals. billing.csv has no date column, so these are totals for ALL bills.
    report["revenue_totals"] = ask_athena("""
            SELECT COUNT(*) AS claims, SUM(total_bill) AS total_billed,
                   SUM(amount_covered) AS insurance_covered, SUM(out_of_pocket) AS out_of_pocket,
                   SUM(IF(claim_status = 'Approved', total_bill, 0)) AS approved_billed
            FROM curated_billing_claims""")[0]

    # Revenue by insurance company
    report["revenue_by_insurer"] = ask_athena("""
            SELECT insurance_provider, COUNT(*) AS claims, SUM(total_bill) AS total_billed,
                   ROUND(100.0 * COUNT_IF(claim_status = 'Approved') / COUNT(*), 1) AS approval_rate_pct
            FROM curated_billing_claims GROUP BY 1 ORDER BY 3 DESC""")

    return report


# =====================================================================
# Turn the answers into a simple web page
# =====================================================================
def make_html_table(rows):
    """Make an HTML table from a list of rows. html.escape keeps any text safe to show."""
    if not rows:
        return "<p><em>No rows.</em></p>"
    heading_cells = ""
    for column_name in rows[0]:
        heading_cells += f"<th>{html.escape(column_name)}</th>"
    body_rows = ""
    for row in rows:
        cells = ""
        for value in row.values():
            cells += f"<td>{html.escape(str(value or ''))}</td>"
        body_rows += "<tr>" + cells + "</tr>"
    return f"<table><tr>{heading_cells}</tr>{body_rows}</table>"


def dollars(amount):
    """1234567.8 -> $1,234,568"""
    return f"${float(amount or 0):,.0f}"


def make_html_page(report):
    visits = report["visits"]
    revenue = report["revenue_totals"]
    page = f"""<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Daily Report {report['report_date']}</title>
<style>body{{font:15px/1.5 -apple-system,Segoe UI,Roboto,sans-serif;max-width:900px;margin:auto;padding:16px;background:#fcfcfb;color:#0b0b0b}}
table{{border-collapse:collapse;width:100%;margin:8px 0 20px}}th,td{{padding:6px 8px;border-bottom:1px solid #e4e3df;text-align:left}}
th{{color:#52514e;font-weight:500}}.note{{background:#fff6e0;padding:8px 12px;border-radius:6px}}</style></head><body>
<h1>Cleveland Clinics daily report</h1><p>{report['report_date']} · generated {report['generated_at']} UTC</p>
<h2>Patient visits</h2><p><b>{visits['visits']}</b> visits · {visits['unique_patients']} unique patients ·
{visits['followups_required']} follow-ups · {visits['nutritionist_referrals']} nutritionist referrals</p>
{make_html_table(report['visits_by_location'])}
<h3>Daily visits, last 30 days</h3>{make_html_table(report['visits_trend_30d'])}
<h2>Common diagnoses</h2><h3>On this day</h3>{make_html_table(report['top_diagnoses_day'])}
<h3>Last 30 days</h3>{make_html_table(report['top_diagnoses_30d'])}
<h2>Revenue</h2><p class="note">The billing data has no date column, so these are running totals across all claims.</p>
<p>Total billed {dollars(revenue['total_billed'])} · covered {dollars(revenue['insurance_covered'])} ·
out of pocket {dollars(revenue['out_of_pocket'])} · approved {dollars(revenue['approved_billed'])}</p>
{make_html_table(report['revenue_by_insurer'])}</body></html>"""
    return page


# =====================================================================
# Lambda starts here every time (from the 9 AM schedule or when I click Test)
# =====================================================================
def lambda_handler(event, context):
    if event is None:
        event = {}

    report_date = pick_report_date(event)
    report = build_report(report_date)

    # Save the two files in S3
    folder = f"{REPORT_FOLDER}{report_date.isoformat()}/"
    s3.put_object(Bucket=BUCKET, Key=folder + "daily_report.json",
                  Body=json.dumps(report, indent=2).encode(), ContentType="application/json")
    s3.put_object(Bucket=BUCKET, Key=folder + "daily_report.html",
                  Body=make_html_page(report).encode(), ContentType="text/html; charset=utf-8")

    # Optional: email a short summary (only if SNS_TOPIC_ARN is set; I did not use this)
    topic = os.environ.get("SNS_TOPIC_ARN")
    if topic:
        visits = report["visits"]
        if report["top_diagnoses_day"]:
            top_diagnosis = report["top_diagnoses_day"][0]["diagnosis"]
        else:
            top_diagnosis = "n/a"
        message = (f"{visits['visits']} visits, {visits['unique_patients']} unique patients on {report_date.isoformat()}.\n"
                   f"Top diagnosis: {top_diagnosis}\n"
                   f"Full report: s3://{BUCKET}/{folder}daily_report.html")
        boto3.client("sns").publish(TopicArn=topic,
                                    Subject=f"Cleveland Clinics daily report {report_date.isoformat()}",
                                    Message=message)

    # This is what shows up as the result when I click Test in the console
    return {"report_date": report_date.isoformat(),
            "visits": report["visits"]["visits"],
            "s3_prefix": f"s3://{BUCKET}/{folder}"}
