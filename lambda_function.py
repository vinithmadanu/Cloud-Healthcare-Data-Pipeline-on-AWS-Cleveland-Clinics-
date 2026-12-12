"""AWS Lambda: build the daily report with Amazon Athena and save it to S3.

Triggered every day at 9 AM by an EventBridge Scheduler schedule (the successor
of "CloudWatch Events" rules). It queries the curated Parquet tables that the
Glue job writes, then stores:
    s3://<REPORT_BUCKET>/<REPORT_PREFIX><date>/daily_report.html
    s3://<REPORT_BUCKET>/<REPORT_PREFIX><date>/daily_report.json
and, if SNS_TOPIC_ARN is set, emails a short summary.

Environment variables
    ATHENA_DATABASE   Glue database with the curated_* tables
    ATHENA_WORKGROUP  Athena workgroup (it holds the results location and a scan limit)
    REPORT_BUCKET     bucket for the report files
    REPORT_PREFIX     default "reports/"
    REPORT_DATE_MODE  "yesterday" (default) or "latest" (most recent day with visits)
    SNS_TOPIC_ARN     optional

Event overrides (for a manual test run): {"report_date": "2023-12-28"}
Only boto3 is used, which the Lambda Python runtime already includes.
"""
from __future__ import annotations

import html
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

import boto3

athena = boto3.client("athena")
s3 = boto3.client("s3")

DB = os.environ.get("ATHENA_DATABASE", "cleveland_clinics")
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "cleveland-clinics")
BUCKET = os.environ.get("REPORT_BUCKET", "")
PREFIX = os.environ.get("REPORT_PREFIX", "reports/")


def run_query(sql: str, timeout_s: int = 60) -> list[dict]:
    qid = athena.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": DB}, WorkGroup=WORKGROUP
    )["QueryExecutionId"]
    deadline = time.time() + timeout_s
    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        if time.time() > deadline:
            athena.stop_query_execution(QueryExecutionId=qid)
            raise TimeoutError(f"Athena query {qid} timed out")
        time.sleep(1)
    if st["State"] != "SUCCEEDED":
        raise RuntimeError(f"Athena query failed: {st.get('StateChangeReason')}\n{sql}")

    rows, header, token = [], None, None
    while True:
        kw = {"QueryExecutionId": qid, "MaxResults": 1000}
        if token:
            kw["NextToken"] = token
        page = athena.get_query_results(**kw)
        for r in page["ResultSet"]["Rows"]:
            vals = [c.get("VarCharValue") for c in r["Data"]]
            if header is None:
                header = vals
            else:
                rows.append(dict(zip(header, vals)))
        token = page.get("NextToken")
        if not token:
            return rows


def report_date_for(event: dict) -> date:
    if event.get("report_date"):
        return date.fromisoformat(event["report_date"])  # validates the format
    if os.environ.get("REPORT_DATE_MODE", "yesterday") == "latest":
        latest = run_query("SELECT CAST(MAX(consultation_date) AS varchar) AS d FROM curated_appointments")
        return date.fromisoformat(latest[0]["d"])
    return datetime.now(timezone.utc).date() - timedelta(days=1)


def build(d: date) -> dict:
    day = f"DATE '{d.isoformat()}'"  # d is a datetime.date, so this is injection-safe
    start = f"DATE '{(d - timedelta(days=29)).isoformat()}'"
    return {
        "report_date": d.isoformat(),
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "visits": run_query(f"""
            SELECT COUNT(*) AS visits, COUNT(DISTINCT patient_id) AS unique_patients,
                   COUNT_IF(followup_required) AS followups_required,
                   COUNT_IF(nutritionist_recommended) AS nutritionist_referrals
            FROM curated_appointments WHERE consultation_date = {day}""")[0],
        "visits_by_location": run_query(f"""
            SELECT COALESCE(b.location, 'Unknown') AS location, COUNT(*) AS visits
            FROM curated_appointments a LEFT JOIN curated_branches b ON a.branch_id = b.branch_id
            WHERE a.consultation_date = {day}
            GROUP BY 1 ORDER BY 2 DESC"""),
        "visits_trend_30d": run_query(f"""
            SELECT CAST(consultation_date AS varchar) AS day, COUNT(*) AS visits
            FROM curated_appointments WHERE consultation_date BETWEEN {start} AND {day}
            GROUP BY 1 ORDER BY 1"""),
        "top_diagnoses_day": run_query(f"""
            SELECT diagnosis, COUNT(*) AS cases FROM curated_appointments
            WHERE consultation_date = {day} GROUP BY 1 ORDER BY 2 DESC LIMIT 10"""),
        "top_diagnoses_30d": run_query(f"""
            SELECT diagnosis, COUNT(*) AS cases,
                   ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS share_pct
            FROM curated_appointments WHERE consultation_date BETWEEN {start} AND {day}
            GROUP BY 1 ORDER BY 2 DESC LIMIT 10"""),
        # billing.csv has no date column, so revenue is a running total, not per day.
        "revenue_totals": run_query("""
            SELECT COUNT(*) AS claims, SUM(total_bill) AS total_billed,
                   SUM(amount_covered) AS insurance_covered, SUM(out_of_pocket) AS out_of_pocket,
                   SUM(IF(claim_status = 'Approved', total_bill, 0)) AS approved_billed
            FROM curated_billing_claims""")[0],
        "revenue_by_insurer": run_query("""
            SELECT insurance_provider, COUNT(*) AS claims, SUM(total_bill) AS total_billed,
                   ROUND(100.0 * COUNT_IF(claim_status = 'Approved') / COUNT(*), 1) AS approval_rate_pct
            FROM curated_billing_claims GROUP BY 1 ORDER BY 3 DESC"""),
    }


def to_html(r: dict) -> str:
    def table(rows: list[dict]) -> str:
        if not rows:
            return "<p><em>No rows.</em></p>"
        head = "".join(f"<th>{html.escape(k)}</th>" for k in rows[0])
        body = "".join("<tr>" + "".join(f"<td>{html.escape(str(v or ''))}</td>" for v in row.values()) + "</tr>"
                       for row in rows)
        return f"<table><tr>{head}</tr>{body}</table>"

    v, rev = r["visits"], r["revenue_totals"]
    money = lambda x: f"${float(x or 0):,.0f}"  # noqa: E731
    return f"""<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Daily Report {r['report_date']}</title>
<style>body{{font:15px/1.5 -apple-system,Segoe UI,Roboto,sans-serif;max-width:900px;margin:auto;padding:16px;background:#fcfcfb;color:#0b0b0b}}
table{{border-collapse:collapse;width:100%;margin:8px 0 20px}}th,td{{padding:6px 8px;border-bottom:1px solid #e4e3df;text-align:left}}
th{{color:#52514e;font-weight:500}}.note{{background:#fff6e0;padding:8px 12px;border-radius:6px}}</style></head><body>
<h1>Cleveland Clinics daily report</h1><p>{r['report_date']} · generated {r['generated_at']} UTC</p>
<h2>Patient visits</h2><p><b>{v['visits']}</b> visits · {v['unique_patients']} unique patients ·
{v['followups_required']} follow-ups · {v['nutritionist_referrals']} nutritionist referrals</p>
{table(r['visits_by_location'])}
<h3>Daily visits, last 30 days</h3>{table(r['visits_trend_30d'])}
<h2>Common diagnoses</h2><h3>On this day</h3>{table(r['top_diagnoses_day'])}
<h3>Last 30 days</h3>{table(r['top_diagnoses_30d'])}
<h2>Revenue</h2><p class="note">The billing data has no date column, so these are running totals across all claims.</p>
<p>Total billed {money(rev['total_billed'])} · covered {money(rev['insurance_covered'])} ·
out of pocket {money(rev['out_of_pocket'])} · approved {money(rev['approved_billed'])}</p>
{table(r['revenue_by_insurer'])}</body></html>"""


def handler(event, context):
    event = event or {}
    d = report_date_for(event)
    report = build(d)
    key = f"{PREFIX}{d.isoformat()}/"
    s3.put_object(Bucket=BUCKET, Key=key + "daily_report.json",
                  Body=json.dumps(report, indent=2).encode(), ContentType="application/json")
    s3.put_object(Bucket=BUCKET, Key=key + "daily_report.html",
                  Body=to_html(report).encode(), ContentType="text/html; charset=utf-8")

    topic = os.environ.get("SNS_TOPIC_ARN")
    if topic:
        v = report["visits"]
        boto3.client("sns").publish(
            TopicArn=topic,
            Subject=f"Cleveland Clinics daily report {d.isoformat()}",
            Message=(f"{v['visits']} visits, {v['unique_patients']} unique patients on {d.isoformat()}.\n"
                     f"Top diagnosis: {(report['top_diagnoses_day'] or [{'diagnosis': 'n/a'}])[0]['diagnosis']}\n"
                     f"Full report: s3://{BUCKET}/{key}daily_report.html"),
        )
    return {"report_date": d.isoformat(), "visits": report["visits"]["visits"], "s3_prefix": f"s3://{BUCKET}/{key}"}


# Console default handler name (lambda_function.lambda_handler)
lambda_handler = handler
