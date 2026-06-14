import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Permite buscar módulos en el directorio principal de ejecución de Airflow
sys.path.append('/opt/airflow')

# Importación segura del script de ingesta
from scripts.ingestion import run_ingestion

default_args = {
    'email_on_failure': False,
    'owner': 'uteq_student',
    'depends_on_past': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

with DAG(
    dag_id='elt_ecommerce_pipeline',
    default_args=default_args,
    description='Pipeline automatizado de Ingesta para E-commerce UTEQ',
    schedule_interval=timedelta(days=1), # Frecuencia de ejecución
    start_date=datetime(2023, 11, 27),
    catchup=False,
) as dag:

    task_extract_load = PythonOperator(
        task_id='Extract_and_Load',
        python_callable=run_ingestion,
    )

    task_extract_load