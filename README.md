# End-to-End-Stock-Market-Data-Engineering-Demo
In this demo, I build a real-time stock market data pipeline using Snowflake, AWS S3, DBT, Apache Airflow, Docker and Finhub API. I'll stream live market data from an API, orchestrate transformations, manage data in Snowflake, and deliver powerful visualizations.

> Based on a tutorial by Jay (https://www.youtube.com/watch?v=JCDrvXwh4BQ). Changes I made: replaced the local MinIO data lake with AWS S3 (the MinIO community Docker image is no longer published), added file metadata to the raw layer.

# Project Architecture
<img width="1786" height="964" alt="Screenshot 2026-10-19 132120" src="https://github.com/user-attachments/assets/ec4edb74-6468-4de1-80e2-aba22421c8f0" />

## Tech stack

| Layer | Tool | Role |
|---|---|---|
| Source | Finnhub REST API | Latest quote per symbol |
| Streaming | Apache Kafka (Docker) | Buffers messages between ingestion and storage |
| Data lake | AWS S3 | Immutable raw JSON files (source of truth) |
| Warehouse | Snowflake | Raw, cleaning, and consumption layers |
| Transformation | DBT | SQL models, tests, lineage |
| Orchestration | Apache Airflow (Docker) | Scheduled loading from S3 to Snowflake |
| BI | Power BI (DirectQuery) | Year-to-date and intraday dashboards |
| Runtime | Docker Compose | Local Kafka, Airflow, and Postgres |

## Design decisions

- **S3 is the landing layer.** Files are never modified, so any downstream bug can be fixed by reprocessing. This matters because Finnhub only returns the current quote, so missed data cannot be re-fetched.
- **The raw layer keeps `VARIANT` and metadata.** API changes cannot break ingestion, and every row traces back to its source file.
- **dbt models are views.** With Power BI DirectQuery, new rows are visible as soon as they land in the raw table, with no rebuild step. The trade-off is that every query recomputes the models, which costs more warehouse compute as data grows.
- **Airflow is used for orchestration practice.** At this scale, Snowpipe could do the load. The goal was to practice scheduling, retries, and task dependencies.


## Getting Started

### Prerequisites
- Docker Desktop (with WSL 2 on Windows)
- Python 3.13+ 
- A Finnhub API key (free tier)
- An AWS account with an S3 bucket and a least-privilege IAM user
- A Snowflake account
- Power BI Desktop (Windows) for the dashboard
  
## Step1: Initialize the Docker
## Step2: Install the Requirements
## Step3: Setting up Producer and Consumer
## Step4: Connect with S3 buckets and store raw data in it.
## Step5: Connect with Snowflake and set up the medallion architecture in Snowflake
## Step6: Config Airflow
## Step7: Connect DBT to process data and do data modeling
## Step8: Connect with PowerBI and set up dashboards


