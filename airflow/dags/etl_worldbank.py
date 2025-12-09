"""
etl_worldbank.py

DAG: World Bank streaming ETL (very large JSON -> streaming -> upsert into worldbank_indicators)
Assumptions:
 - uses ijson streaming generator in etl.extractors.stream_worldbank_json
 - PostgresLoader.upsert_worldbank_batch handles batch upserts and unique constraints
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from datetime import datetime, timedelta
import os
import json
import logging
import pandas as pd

from etl.extractors import stream_worldbank_json
from etl.cleaners import WorldBankCleaner
from etl.loaders import PostgresLoader

log = logging.getLogger("airflow.etl_worldbank")
log.setLevel(logging.INFO)

DB_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://postgres:postgres@postgres:5432/analytics_dw")
DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/data")

default_args = {
    "owner": "etl",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": False
}

with DAG(
    dag_id="etl_worldbank",
    start_date=datetime(2025,1,1),
    schedule_interval="@weekly",
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    tags=["etl","worldbank","streaming"]
) as dag:

    wait_json = FileSensor(
        task_id="wait_worldbank_json",
        fs_conn_id="fs_default",
        filepath=os.path.join(DATA_DIR, "worldbank", "worldbank_indicators.json"),
        poke_interval=5,
        timeout=60*60*6,  
        mode="poke"
    )

    def stream_and_upsert(**kwargs):
        run_meta = {"dag":"etl_worldbank", "run_id": kwargs.get("run_id")}
        try:
            json_path = os.path.join(DATA_DIR, "worldbank", "worldbank_indicators.json")
            loader = PostgresLoader(DB_URL)
            cleaner = WorldBankCleaner()

            total = 0
            batch_no = 0
            for batch in stream_worldbank_json(json_path, batch_size=5000):
                batch_no += 1
                # clean batch via pandas
                df = pd.DataFrame(batch)
                df_clean = cleaner.clean(df)
                rows = df_clean.to_dict(orient='records')
                # upsert using loader (handles temp table & conflict)
                inserted = loader.upsert_worldbank_batch(rows)
                total += inserted
                log.info(json.dumps({**run_meta, "event":"batch_upserted", "batch_no": batch_no, "rows": inserted}))
            log.info(json.dumps({**run_meta, "event":"worldbank_complete", "total_rows_upserted": total}))
        except FileNotFoundError as e:
            log.error(json.dumps({**run_meta, "error_type":"MISSING_FILE", "message": str(e)}))
            raise
        except Exception as e:
            log.error(json.dumps({**run_meta, "error_type":"STREAMING_FAILURE", "message": str(e)}))
            raise

    stream_task = PythonOperator(
        task_id="stream_and_upsert_worldbank",
        python_callable=stream_and_upsert,
        provide_context=True
    )

    wait_json >> stream_task
