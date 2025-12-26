from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import sqlite3
import os

# Folders
RAW_DIR = "/root/airflow_project/raw"
CLEAN_DIR = "/mnt/c/Users/Admin/Downloads"
DB_PATH = "/mnt/c/Users/Admin/Downloads/data.db"

# Default DAG args
default_args = {
    'owner': 'kalai',
    'start_date': datetime(2025, 12, 17),
    'retries': 1
}

dag = DAG(
    'generic_csv_etl_dag',
    default_args=default_args,
    description='Generic CSV ETL DAG (extract → transform → load)',
    schedule_interval='*/2 * * * *',  # manual trigger
    catchup=False
)

# --- Extract ---
def extract():
    """Read all CSVs and save temporary pickle files"""
    os.makedirs('/tmp/etl', exist_ok=True)
    for file in os.listdir(RAW_DIR):
        if file.endswith(".csv"):
            df = pd.read_csv(os.path.join(RAW_DIR, file))
            df.to_pickle(f"/tmp/etl/{file}.pkl")
            print(f"Extracted: {file}")

# --- Transform ---
def transform():
    """Remove fully empty rows and columns from all extracted CSVs"""
    for file in os.listdir('/tmp/etl'):
        df = pd.read_pickle(f"/tmp/etl/{file}")
        df = df.dropna(how='all')          # remove empty rows
        df = df.dropna(axis=1, how='all')  # remove empty columns
        df.to_pickle(f"/tmp/etl/{file}")   # overwrite transformed
        print(f"Transformed: {file}")

# --- Load ---
def load():
    """Save cleaned CSVs and insert into SQLite"""
    os.makedirs(CLEAN_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    
    for file in os.listdir('/tmp/etl'):
        df = pd.read_pickle(f"/tmp/etl/{file}")
        # Save cleaned CSV
        cleaned_file_name = f"cleaned_{file.replace('.pkl','.csv')}"
        df.to_csv(os.path.join(CLEAN_DIR, cleaned_file_name), index=False)
        # Save to SQLite
        table_name = file.replace(".csv.pkl", "")
        df.to_sql(table_name, conn, if_exists='replace', index=False)
        print(f"Loaded: {cleaned_file_name} → table {table_name}")
    
    conn.close()
    print("✅ All CSV files processed successfully")

# --- Tasks ---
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

# --- DAG flow ---
extract_task >> transform_task >> load_task

