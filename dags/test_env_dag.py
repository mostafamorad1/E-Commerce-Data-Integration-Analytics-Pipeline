from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

def hello_olist():
    print("Airflow 3.4 & Olist Environment Ready!")

with DAG(
    dag_id="test_env_dag",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    PythonOperator(task_id="test_task", python_callable=hello_olist)