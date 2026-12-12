# Cloud-Healthcare-Data-Pipeline-on-AWS-Cleveland-Clinics-
Built an end-to-end AWS ETL pipeline for 8 hospital data tables: raw CSVs in S3, Glue crawler + PySpark job to curated Parquet, Redshift Serverless load with 9 analytics queries, and a Lambda + Athena daily report scheduled by EventBridge. Also packaged a local Docker version and kept costs low with S3 lifecycle rules.
