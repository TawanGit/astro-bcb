from airflow import DAG 
from datetime import datetime


from airflow.operators.python_operator import PythonOperator 
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook 

import pandas as pd
import requests 
import logging 

from io import StringIO

dag = DAG(
    'fin_cotacoes_bcb_classic',
    schedule_interval='@daily',
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'start_date': datetime(2025, 1, 1),
        'catchup': False
    },
    tags=["bcb"]
)


#### Extract ###

def extract(**kwargs):
    ds_nodash = kwargs["ds_nodash"]
    ##20230103
    base_url = "https://www4.bcb.gov.br/Download/fechamento/"
    full_url = base_url + ds_nodash + ".csv"
    logging.warning(full_url)
    
    try:
        response = requests.get(full_url) 
        if response.status_code == 200: 
            csv_data = response.content.decode('utf-8')
            return csv_data
    except Exception as e:
        logging.error(e)

extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract,
    provide_context=True,
    dag=dag
)