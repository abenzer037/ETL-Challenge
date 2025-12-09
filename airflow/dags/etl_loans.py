"""
etl_loans.py

DAG: Student Loan schools ETL (Excel -> clean -> load into student_loan_schools)
Assumptions:
 - Excel file at DATA_DIR/loans/fedschoolcodelist.xlsx
 - Uses etl.extractors.load_school_excel and etl.loaders.PostgresLoader
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from datetime import datetime, timedelta
import os
import json
import logging

from etl.extractors import load_school_excel
from etl.cleaners import SchoolCleaner
from etl.loaders import PostgresLoader

log = logging.getLogger("airflow.etl_loans")
log.setLevel(logging.INFO)

DB_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://postgres:postgres@postgres:5432/analytics_dw")
DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/data")

default_args = {
    "owner": "etl",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False
}

with DAG(
    dag_id="etl_loans",
    start_date=datetime(2025,1,1),
    schedule_interval="@daily",
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    tags=["etl","loans"]
) as dag:

    wait_xlsx = FileSensor(
        task_id="wait_fedschool_xlsx",
        fs_conn_id="fs_default",
        filepath=os.path.join(DATA_DIR, "loans", "fedschoolcodelist.xlsx"),
        poke_interval=5,
        timeout=60*60,
        mode="poke"
    )

    def extract_clean_load_schools(**kwargs):
        run_meta = {"dag":"etl_loans", "run_id": kwargs.get("run_id")}
        try:
            excel_path = os.path.join(DATA_DIR, "loans", "fedschoolcodelist.xlsx")
            raw = load_school_excel(excel_path)
            log.info(json.dumps({**run_meta, "event":"extracted_rows", "rows": len(raw)}))

            cleaner = SchoolCleaner()
            clean_df = cleaner.clean(raw)
            log.info(json.dumps({**run_meta, "event":"cleaned_rows", "rows": len(clean_df)}))

            loader = PostgresLoader(DB_URL)
            inserted = loader.load_schools(clean_df)
            log.info(json.dumps({**run_meta, "event":"loaded_rows", "rows_loaded": inserted}))

        except FileNotFoundError as e:
            log.error(json.dumps({**run_meta, "error_type":"MISSING_FILE", "message": str(e)}))
            raise
        except Exception as e:
            log.error(json.dumps({**run_meta, "error_type":"ETL_FAILURE", "message": str(e)}))
            raise

    etl_schools = PythonOperator(
        task_id="extract_clean_load_schools",
        python_callable=extract_clean_load_schools,
        provide_context=True
    )

    wait_xlsx >> etl_schools
