# airflow/dags/etl_master_dag.py
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from datetime import datetime

with DAG("etl_master", start_date=datetime(2025,1,1), schedule_interval="@daily", catchup=False) as dag:
    start = DummyOperator(task_id="start")
    run_banking = DummyOperator(task_id="run_banking")   # you can wire ExternalTaskSensor if you want cross-DAG triggers
    run_worldbank = DummyOperator(task_id="run_worldbank")
    run_loans = DummyOperator(task_id="run_loans")
    end = DummyOperator(task_id="end")

    start >> [run_banking, run_worldbank, run_loans] >> end
