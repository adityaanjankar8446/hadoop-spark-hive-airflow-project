from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime

default_args = {
    'owner': 'aditya',
    'start_date': datetime(2024, 1, 1),
    'retries': 1
}

with DAG(
    dag_id='trade_pipeline_dag_v6',
    default_args=default_args,
    schedule_interval=None,
    catchup=False
) as dag:

    run_spark_job = SparkSubmitOperator(
        task_id='run_spark_job',
        application='/opt/spark-apps/hadoop_transformation_airflow3.py',
        conn_id='spark_default',
        verbose=True
    )