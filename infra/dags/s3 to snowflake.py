import os
import snowflake.connector

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta




BUCKET = "amazon-s3-stockstreaming-bucket"
AWS_REGION ='xxx'


SNOWFLAKE_USER = "xxxx"
SNOWFLAKE_PASSWORD = "xxxx"
SNOWFLAKE_ACCOUNT = "xxxx"
SNOWFLAKE_WAREHOUSE = "compute_wh"
SNOWFLAKE_DB = "stocks_streaming"
SNOWFLAKE_SCHEMA = "raw"



def copy_from_s3():
    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        account=SNOWFLAKE_ACCOUNT,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA,
    )
    try:
        cur = conn.cursor()
        cur.execute("""
            COPY INTO stocks_streaming.raw.stocks_quotes_raw (v, filename, file_row_number)
            FROM (
                select 
                    $1, 
                    metadata$filename,
                    metadata$file_row_number
                from @s3_stock_stage)
            PATTERN = '.*[.]json'
        """)
        # print the result so the Airflow log shows which files were loaded
        for row in cur.fetchall():
            print(row)
        cur.close()
    finally:
        conn.close()



default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026,10,14),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "s3_to_snowflake",
    default_args=default_args,
    schedule_interval="*/5 * * * *",    #every 5 minutes
    catchup=False,
) as dag:

    task1 = PythonOperator(
        task_id="copy_from_s3",
        python_callable=copy_from_s3,
    )

