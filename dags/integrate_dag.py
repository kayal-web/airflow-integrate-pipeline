from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from datetime import datetime
import pandas as pd
import os
from collections import defaultdict

RAW_DIR = "/root/airflow_project/raw"
TMP_DIR = "/tmp/generic_etl"
CLEAN_DIR = "/mnt/c/Users/Admin/Downloads/airflow_clean"


def notify_failure(context):
    task = context["task_instance"]
    execution_time = context.get("logical_date")

    subject = f"[Airflow] TASK Failed: {task.dag_id}"
    body = f"""
    <h3>Task Failure Alert</h3>
    <b>DAG:</b> {task.dag_id}<br>
    <b>Task:</b> {task.task_id}<br>
    <b>Execution Time:</b> {execution_time}<br>
    <b>Log:</b> <a href="{task.log_url}">View Logs</a>
    """

    send_email(
        to=["kalais02737@gmail.com"],
        subject=subject,
        html_content=body
    )


def notify_success(context):
    dag_run = context.get("dag_run")
    execution_time = context.get("logical_date")

    subject = f"[Airflow] DAG Succeeded: {dag_run.dag_id}"
    body = f"""
    <h3>DAG Successfully Completed</h3>
    <b>DAG:</b> {dag_run.dag_id}<br>
    <b>Execution Time:</b> {execution_time}<br>
    """

    send_email(
        to=["kalais02737@gmail.com"],
        subject=subject,
        html_content=body
    )


def extract_and_concat():
    os.makedirs(TMP_DIR, exist_ok=True)

    csv_files = [f for f in os.listdir(RAW_DIR) if f.endswith(".csv")]
    if not csv_files:
        raise FileNotFoundError("No CSV files found in RAW_DIR")

    dataset_map = defaultdict(list)

    for file in csv_files:
        dataset = file.split("_v")[0].lower()
        dataset_map[dataset].append(file)

    for dataset, files in dataset_map.items():
        dfs = []
        all_columns = set()

        for file in files:
            df = pd.read_csv(os.path.join(RAW_DIR, file))
            df = df.dropna(how="all")
            dfs.append(df)
            all_columns.update(df.columns)

        aligned_dfs = []
        for df in dfs:
            for col in all_columns:
                if col not in df.columns:
                    df[col] = None
            aligned_dfs.append(df[list(all_columns)])

        final_df = pd.concat(aligned_dfs, ignore_index=True, sort=False)
        final_df.to_pickle(f"{TMP_DIR}/{dataset}.pkl")


def harmonize_and_clean():
    os.makedirs(CLEAN_DIR, exist_ok=True)

    for file in os.listdir(TMP_DIR):
        if file.endswith(".pkl"):
            df = pd.read_pickle(os.path.join(TMP_DIR, file))
            output_file = f"{file.replace('.pkl','')}_cleaned.csv"
            df.to_csv(os.path.join(CLEAN_DIR, output_file), index=False)


with DAG(
    dag_id="integrate_pipeline",
    start_date=datetime(2025, 12, 16),
    schedule_interval="*/30 * * * *",
    catchup=False,
    on_success_callback=notify_success,
    tags=["generic", "etl"]
) as dag:

    extract = PythonOperator(
        task_id="extract_and_concat",
        python_callable=extract_and_concat,
        on_failure_callback=notify_failure
    )

    harmonize = PythonOperator(
        task_id="harmonize_and_clean",
        python_callable=harmonize_and_clean,
        on_failure_callback=notify_failure
    )

    extract >> harmonize

