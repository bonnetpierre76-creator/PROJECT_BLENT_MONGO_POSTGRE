from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta

import sys
sys.path.append("/home/bonne/BLENT_PROJECT_1")

from transfert_mongo_to_postgres import etl_mongo_to_postgres


# =========================
# CONFIGURATION GLOBALE
# =========================
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# =========================
# WRAPPER (Airflow context)
# =========================
def wrapper(**context):
    execution_date = context["logical_date"]  # moderne Airflow 2+
    etl_mongo_to_postgres(execution_date)


# =========================
# DAG DEFINITION
# =========================
with DAG(
    dag_id="dag_mongo_to_postgres",
    start_date=datetime(2020, 1, 1),
    schedule="@daily",   # remplace schedule_interval
    catchup=True,
    default_args=default_args
) as dag:

    task = PythonOperator(
        task_id="etl_mongo_to_postgres",
        python_callable=wrapper   # plus de provide_context
    )