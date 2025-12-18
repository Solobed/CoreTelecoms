from airflow.sdk import DAG
import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from coretelecoms.include.task_requirements import _call_logs_data_ingestion, _social_medias_data_ingestion, _website_data_ingestion, task_failure_alert


default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": task_failure_alert
}

with DAG(
    dag_id="coretelecoms_data_pipeline",
    start_date=pendulum.datetime(2025, 12, 17, tz="UTC"),
    schedule="0 22 * * *",
    catchup=False,
    default_args=default_args,
) as dag:

    call_logs_data_ingestion = PythonOperator(
        task_id="call_logs_data_ingestion",
        python_callable=_call_logs_data_ingestion
    )

    social_medias_data_ingestion = PythonOperator(
        task_id="social_medias_data_ingestion",
        python_callable=_social_medias_data_ingestion
    )

    website_data_ingestion = PythonOperator(
        task_id="website_data_ingestion",
        python_callable=_website_data_ingestion
    )

    data_warehouse_ingestion = BashOperator(
        task_id="data_warehouse_ingestion",
        bash_command="""
        dbt run \
        --vars '{ "run_date": "{{ ds }}" }'
        """
    )


    call_logs_data_ingestion >> social_medias_data_ingestion >> website_data_ingestion >> data_warehouse_ingestion