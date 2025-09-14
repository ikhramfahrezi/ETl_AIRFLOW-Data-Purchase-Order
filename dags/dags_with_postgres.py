from datetime import datetime, timedelta
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
import pandas as pd
from sqlalchemy import create_engine, text
import os

data = os.path.join(os.environ['AIRFLOW_HOME'], 'raw_data', 'rekap_300_PO_variatif_final.csv')


def extract(**kwargs):
    try:
        df = pd.read_csv(data)
        kwargs['ti'].xcom_push(key='df', value=df)
        return df
    except Exception as e:
        raise ValueError(f"Error in extract: {e}")

def transform(**kwargs):
    try:
        df = kwargs['ti'].xcom_pull(key='df')
        df['Nominal'] = pd.to_numeric(df['Nominal'], errors='coerce')
        df = df[df['Nominal'] > 10000000]
        kwargs['ti'].xcom_push(key='transform', value=df)
        return df
    except Exception as e:
        raise ValueError(f"Errror in transfrom: {e}")
    
def load(**kwargs):
    try:
        df = kwargs['ti'].xcom_pull(key='transform')
        conn = BaseHook.get_connection('postgres_localhost')
        db_url = f"postgresql://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
        engine = create_engine(db_url) 

        with engine.connect() as conn:
            conn.execute(text("""
                create table if not exists purchase_order(
                PO varchar(20),
                Bulan varchar(15),
                Toko varchar(100),
                Nominal numeric
                );
            """))
        df.to_sql(name='purchase_order', con=engine, if_exists='replace', index=False)
        return df
    except Exception as e:
        raise ValueError(f"Erorr in load: {e}")


default_args =  {
    'owner': 'Fahrezi',
    'retries': 5,
    'retry_delay': timedelta(minutes=5)
}

with DAG(
    'dag_with_postgres',
    default_args=default_args,
    start_date=datetime(2025, 9, 14),
    schedule_interval='0 0 * * *',
) as dag:
    extract_task = PythonOperator(
        task_id='extract_data',
        python_callable=extract,
    )
    
    transform_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform,
    )
    
    load_task = PythonOperator(
        task_id='load_data',
        python_callable=load,
    )
    extract_task >> transform_task >> load_task