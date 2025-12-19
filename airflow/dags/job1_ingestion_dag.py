from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="job1_ingestion",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["final-project"],
) as dag:
    run_producer = BashOperator(
        task_id="run_producer",
        bash_command="python src/job1_producer.py",
    )
