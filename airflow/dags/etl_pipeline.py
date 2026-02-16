from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    'retries': 2
}

with DAG(
    dag_id='customer_etl_pipeline',
    start_date=datetime(2025, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args
) as dag:

    generate = BashOperator(
        task_id='generate_data',
        bash_command='python /opt/airflow/scripts/generate_data.py'
    )

    transform = BashOperator(
        task_id='spark_transform',
        bash_command='spark-submit /opt/airflow/scripts/spark_etl.py'
    )

    load = BashOperator(
        task_id='load_scylla',
        bash_command='python /opt/airflow/scripts/load_to_scylla.py'
    )

    generate >> transform >> load
