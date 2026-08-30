from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    'owner': 'aditya',
    'start_date': datetime(2024, 1, 1),
    'retries': 1
}

with DAG(
    dag_id='trade_pipeline_dag_v5',
    default_args=default_args,
    schedule_interval=None,
    catchup=False
) as dag:

    # # Step 1: Upload file to HDFS (Bronze)
    # ingest_to_hdfs = BashOperator(
    #     task_id='ingest_to_hdfs',
    #     bash_command="""
    #     docker cp C:/Users/user/Downloads/trade_data_output/trade_data_part_1.csv /tmp/
    #     hdfs dfs -put -f /tmp/trade_data_part_1.csv /data/bronze/trade_csv/
    #     """
    # )

    # Step 2: Run Spark Job
    run_spark_job = BashOperator(
        task_id='run_spark_job',
        bash_command="""
        docker exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark-apps/hadoop_transformation_airflow3.py
        """)


    # # Step 3: Validate Silver Output
    # validate_silver = BashOperator(
    #     task_id='validate_silver',
    #     bash_command="""
    #     hdfs dfs -ls /data/silver/
    #     """
    # )

    # ingest_to_hdfs >> run_spark_job >> validate_silver