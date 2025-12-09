"""
etl_banking.py

DAG: banking ETL (train.csv + test.csv -> merged -> clean -> load into banking_marketing)
Assumptions:
 - helper modules importable: etl.extractors, etl.cleaners, etl.loaders
 - environment:
     DATABASE_URL (sqlalchemy style)
     DATA_DIR (path where /banking/train.csv and /banking/test.csv live)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from datetime import datetime, timedelta
import os
import json
import logging


from etl.extractors import load_banking_csvs
from etl.cleaners import BankMarketingCleaner
from etl.loaders import PostgresLoader

log = logging.getLogger("airflow.etl_banking")
log.setLevel(logging.INFO)

DB_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://postgres:postgres@postgres:5432/analytics_dw")
DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/data")

default_args = {
    "owner": "etl",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False
}

with DAG(
    dag_id="etl_banking",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    tags=["etl", "banking"]
) as dag:

    wait_train = FileSensor(
        task_id="wait_train_csv",
        fs_conn_id="fs_default",
        filepath=os.path.join(DATA_DIR, "banking", "train.csv"),
        poke_interval=5,
        timeout=60 * 60,
        mode="poke"
    )

    wait_test = FileSensor(
        task_id="wait_test_csv",
        fs_conn_id="fs_default",
        filepath=os.path.join(DATA_DIR, "banking", "test.csv"),
        poke_interval=5,
        timeout=60 * 60,
        mode="poke"
    )

    def extract_clean_load(**kwargs):
        run_meta = {"dag": "etl_banking", "run_id": kwargs.get("run_id")}
        try:
            train_path = os.path.join(DATA_DIR, "banking", "train.csv")
            test_path = os.path.join(DATA_DIR, "banking", "test.csv")
            log.info(json.dumps({**run_meta, "event": "start_extract", "train": train_path, "test": test_path}))

            # Extract (merged with source column)
            df = load_banking_csvs(train_path, test_path)
            log.info(json.dumps({**run_meta, "event": "extracted_rows", "rows": len(df)}))

            # Clean
            cleaner = BankMarketingCleaner()
            df_clean = cleaner.clean(df)
            log.info(json.dumps({**run_meta, "event": "cleaned_rows", "rows": len(df_clean)}))

            # Map default->credit_default column that DB expects (loader handles alignment)
            if 'default' in df_clean.columns:
                df_clean = df_clean.rename(columns={'default': 'credit_default'})

            # Load (idempotent bulk insert/upsert via loader)
            loader = PostgresLoader(DB_URL)
            inserted = loader.load_banking(df_clean)
            log.info(json.dumps({**run_meta, "event": "loaded_rows", "rows_loaded": inserted}))

        except FileNotFoundError as e:
            log.error(json.dumps({**run_meta, "error_type": "MISSING_FILE", "message": str(e)}))
            raise
        except Exception as e:
            log.error(json.dumps({**run_meta, "error_type": "ETL_FAILURE", "message": str(e)}))
            raise

    etl_task = PythonOperator(
        task_id="extract_clean_load_banking",
        python_callable=extract_clean_load,
        provide_context=True
    )

    wait_train >> wait_test >> etl_task
