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

| Requirement | Notes |
|---|---|
| [Docker Desktop](https://www.docker.com/products/docker-desktop/) | On Windows, WSL 2 is required (`wsl --install`, then restart) |
| Python 3.13 | Tested on 3.13 <!-- TODO: confirm with `python --version` --> |
| [Finnhub](https://finnhub.io/) account | Free tier API key |
| AWS account | One S3 bucket and an IAM user scoped to that bucket |
| Snowflake account | A trial account is enough |
| Power BI Desktop | Windows only, needed for the dashboard |

> **Cost note:** Snowflake is the only component that can get expensive. Use an X-Small warehouse with `AUTO_SUSPEND = 60` and a resource monitor (see [step 4](#4-set-up-snowflake)).

### 1. Clone the repository and configure secrets

```bash
git clone https://github.com/<your-username>/real-time-stocks-mds.git
cd real-time-stocks-mds

cp .env.example .env
cp infra/.env.example infra/.env
```

On Windows PowerShell, use `Copy-Item` instead of `cp`. Fill in both `.env` files:

| Variable | Used by | Description |
|---|---|---|
| `FINNHUB_API_KEY` | producer | Finnhub API key |
| `KAFKA_BOOTSTRAP_SERVERS` | producer, consumer | Default `host.docker.internal:29092` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` | consumer | IAM user with access to one bucket only |
| `S3_BUCKET` | consumer, DAG | Bucket name |
| `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_ACCOUNT` | Airflow, dbt | Snowflake credentials |
| `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DB`, `SNOWFLAKE_SCHEMA` | Airflow, dbt | Target objects |

> **Never commit `.env`.** It is listed in `.gitignore`.

### 2. Start the infrastructure

```bash
cd infra
docker compose up -d
docker compose ps
```

All services should show `Up`:

| Service | Purpose | URL |
|---|---|---|
| `zookeeper`, `kafka` | Message broker | `localhost:29092` (from the host) |
| `kafdrop` | Kafka web UI | http://localhost:9000 |
| `airflow-webserver`, `airflow-scheduler` | Orchestration | http://localhost:8080 |
| `airflow-postgres` | Airflow metadata database | `localhost:5432` |

**First run only:** initialize the Airflow database and create a login.

```bash
docker compose run --rm airflow-webserver airflow db migrate
docker compose run --rm airflow-webserver airflow users create \
  --username admin --password <choose-a-password> \
  --firstname <first> --lastname <last> \
  --role Admin --email <email>
docker compose restart airflow-webserver airflow-scheduler
```

Verify: http://localhost:8080 shows the Airflow login page, and `docker compose ps` shows both Airflow containers as `Up` and not `Restarting`.

> If the Airflow containers keep restarting, the database was not initialized. See [Troubleshooting](docs/TROUBLESHOOTING.md).

### 3. Create the Kafka topic

Open http://localhost:9000, click **New**, and create:

| Field | Value |
|---|---|
| Topic name | `stock-quotes` |
| Number of partitions | `3` |
| Replication factor | `1` (single broker) |

### 4. Set up Snowflake

Run the following as `ACCOUNTADMIN` in a worksheet. Adjust names if you changed them in `.env`.

```sql
-- Cost control
ALTER WAREHOUSE compute_wh SET
    AUTO_SUSPEND   = 60
    AUTO_RESUME    = TRUE;

CREATE RESOURCE MONITOR stock_monitor
    WITH CREDIT_QUOTA = 10 FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
    TRIGGERS ON 80 PERCENT DO NOTIFY
             ON 100 PERCENT DO SUSPEND;
ALTER WAREHOUSE compute_wh SET RESOURCE_MONITOR = stock_monitor;

-- Database and schemas
CREATE DATABASE IF NOT EXISTS stocks_streaming;
CREATE SCHEMA IF NOT EXISTS stocks_streaming.raw;
CREATE SCHEMA IF NOT EXISTS stocks_streaming.cleaning;
CREATE SCHEMA IF NOT EXISTS stocks_streaming.consumption;

-- Raw table: the original JSON plus load metadata
CREATE TABLE IF NOT EXISTS stocks_streaming.raw.stocks_quotes_raw (
    v               VARIANT,
    filename        STRING,
    file_row_number NUMBER,
    loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

Then connect Snowflake to S3 (storage integration and stage). <!-- TODO: link to sql/s3_integration.sql and describe whether you use a storage integration or the download-and-PUT approach -->

Verify: `LIST @<your_stage>;` returns the files in your bucket.

### 5. Install Python dependencies

```bash
# from the repository root
python -m venv venv

# Windows PowerShell
.\venv\Scripts\Activate.ps1
# macOS / Linux
source venv/bin/activate

pip install -r requirements.txt
```

The prompt should now start with `(venv)`.

### 6. Run the producer and consumer

Open two terminals, activate the virtual environment in each, then run:

```bash
# Terminal 1
python producer/producer.py

# Terminal 2
python consumer/consumer.py
```

Verify:

- The producer prints `Producing: {...}` roughly every 6 seconds.
- In Kafdrop, **stock-quotes → View Messages** shows new JSON messages.
- The consumer prints `Saved s3://<bucket>/<SYMBOL>/<timestamp>.json`, and the files appear in your S3 bucket.

> The US market is open Monday to Friday, 9:30 to 16:00 Eastern. Outside those hours Finnhub keeps returning the last close, so prices will not change.

### 7. Load data into Snowflake with Airflow

1. Open http://localhost:8080 and sign in.
2. Find the `s3_to_snowflake` DAG and toggle it on.
3. Click **Trigger DAG** to run it once. After that it runs every 5 minutes.

Verify in Snowflake:

```sql
SELECT symbol, COUNT(*) AS rows_loaded
FROM stocks_streaming.raw.stocks_quotes_raw
GROUP BY symbol;
```

### 8. Build the dbt models

```bash
cd dbt_stocks/dbt_stocks
dbt debug      # checks the project and the Snowflake connection
dbt run
dbt test
```

All models are views, so there is nothing to refresh: new rows in the raw table are visible immediately.

Verify:

```sql
SELECT * FROM stocks_streaming.consumption.consumption_kpi LIMIT 10;
```

### 9. Open the dashboard

1. In Power BI Desktop: **Get Data → Snowflake**.
2. Enter your account server (`<account>.snowflakecomputing.com`) and warehouse.
3. Choose **DirectQuery** and select the views in the `consumption` schema.

<!-- TODO: add a dashboard screenshot -->

### Stopping and restarting

```bash
# Stop the scripts with Ctrl+C in each terminal

# Stop the containers (data and Airflow setup are kept)
cd infra
docker compose stop

# Start again later
docker compose up -d
```

> Do not use `docker compose down -v`. It deletes the Airflow database volume, and you would need to repeat the first-run initialization.

If you are not using the pipeline, also suspend the Snowflake warehouse and stop the producer to avoid unnecessary cost.

