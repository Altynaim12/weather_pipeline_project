from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="job2_clean_store",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@hourly",
    catchup=False,
    tags=["final-project"],
) as dag:
    run_cleaner = BashOperator(
        task_id="run_cleaner",
        bash_command="python src/job2_cleaner.py",
    )
