from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import sqlite3
import os

# Paths updated to Windows Downloads (accessible from Windows directly)
RAW_PATH = "/root/airflow_project/raw/sales_v1.csv"
CLEAN_PATH = "/mnt/c/Users/Admin/Downloads/cleaned_sales_v1.csv"
DB_PATH = "/mnt/c/Users/Admin/Downloads/data.db"

# Default DAG args
default_args = {
    'owner': 'kalai',
    'start_date': datetime(2025, 12, 17),
    'retries': 1
}

dag = DAG(
    'csv_etl_dag',
    default_args=default_args,
    description='CSV ETL DAG with Windows-accessible DB',
    schedule_interval='*/30 * * * *',  # every 30 minutes
    catchup=False
)

def extract():
    """Read CSV file"""
    if not os.path.exists(RAW_PATH):
        raise FileNotFoundError(f"{RAW_PATH} does not exist")
    df = pd.read_csv(RAW_PATH)
    df.to_pickle('/tmp/extracted.pkl')  # temporary storage for next task

def transform():
    """Remove empty rows/columns"""
    df = pd.read_pickle('/tmp/extracted.pkl')
    df = df.dropna(how='all')          # remove empty rows
    df = df.dropna(axis=1, how='all')  # remove empty columns
    df.to_pickle('/tmp/transformed.pkl')

def load():
    """Save cleaned CSV and insert into SQLite (Windows-accessible)"""
    df = pd.read_pickle('/tmp/transformed.pkl')
    
    # Ensure folder exists
    os.makedirs(os.path.dirname(CLEAN_PATH), exist_ok=True)
    
    # Save CSV
    df.to_csv(CLEAN_PATH, index=False)
    
    # Save to SQLite
    conn = sqlite3.connect(DB_PATH)
    df.to_sql('cleaned_data', conn, if_exists='replace', index=False)
    conn.close()
    print(f"✅ CSV and DB saved to Windows Downloads")

# Tasks
extract_task = PythonOperator(
    task_id='extract_task',
    python_callable=extract,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform_task',
    python_callable=transform,
    dag=dag
)

load_task = PythonOperator(
    task_id='load_task',
    python_callable=load,
    dag=dag
)

# Task dependencies
extract_task >> transform_task >> load_task

