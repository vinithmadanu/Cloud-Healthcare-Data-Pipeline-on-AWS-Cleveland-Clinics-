# Runs my Cleveland Clinics pipeline on any computer with Docker, without an AWS account.
#   docker compose up --build
# or
#   docker build -t cleveland-clinics .
#   docker run --rm -v "$(pwd)/output:/app/output" cleveland-clinics
#
# Step 1 cleans the 8 CSV files with my Glue script (Spark on this computer).
# Step 2 makes the daily report with my Lambda script (DuckDB stands in for Athena).
# Results go to /app/output (curated/ Parquet tables and reports/<date>/).

FROM python:3.11-slim-bookworm

# Spark needs Java
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

# The Python tools my scripts use
RUN pip install --no-cache-dir pyspark==3.5.3 duckdb==1.1.3 pandas==2.2.3 pyarrow==17.0.0

WORKDIR /app

# My scripts and the raw data
COPY 3_code_simplified/ ./3_code_simplified/
COPY data/ ./data/
COPY run_local_pipeline.py ./

ENV DATA_FOLDER=/app/data \
    OUTPUT_FOLDER=/app/output \
    PYTHONUNBUFFERED=1

CMD ["python", "run_local_pipeline.py"]
