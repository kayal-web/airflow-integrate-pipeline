from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import os
import shutil


RAW_DIR = "/root/airflow_project/raw/"
PROCESSED_DIR = "/root/airflow_project/processed/"
LOG_DIR = "/root/airflow_project/logs/"
DOWNLOAD_DIR = "/mnt/c/Users/Admin/Downloads/airflow_outputs/"

os.makedirs(PROCESSED_DIR, exist_ok=True)
os.makedirs(LOG_DIR, exist_ok=True)
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

LOG_FILE = os.path.join(LOG_DIR, "pipeline.log")


def write_log(message):
    with open(LOG_FILE, "a") as f:
        f.write(f"{datetime.now()} - {message}\n")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def check_file_exists(**context):
    files = [f for f in os.listdir(RAW_DIR) if f.endswith(".csv")]

    if not files:
        write_log("ERROR: No CSV files found in raw directory")
        raise FileNotFoundError("No CSV files found in raw directory")

    write_log(f"Found CSV files: {files}")
    context["ti"].xcom_push(key="file_list", value=files)


def ingest_data(**context):
    files = context["ti"].xcom_pull(key="file_list")
    ingested_files = []

    for f in files:
        df = pd.read_csv(os.path.join(RAW_DIR, f))
        write_log(f"Ingested {f} with shape {df.shape}")

        output_file = os.path.join(PROCESSED_DIR, f"ingested_{f}")
        df.to_csv(output_file, index=False)

        ingested_files.append(output_file)
        write_log(f"Ingested file saved at {output_file}")

    context["ti"].xcom_push(key="ingested_files", value=ingested_files)


def validate_data(**context):
    files = context["ti"].xcom_pull(key="ingested_files")
    validated_files = []

    for file in files:
        df = pd.read_csv(file)

        for col in df.columns:
            if df[col].dtype in ["int64", "float64"]:
                df[col] = df[col].fillna(0)
            else:
                df[col] = df[col].fillna("unknown")

        numeric_cols = df.select_dtypes(include=["int64", "float64"]).columns
        for col in numeric_cols:
            neg_count = (df[col] < 0).sum()
            if neg_count > 0:
                write_log(f"{neg_count} negative values fixed in {col} ({file})")
                df[col] = df[col].abs()

        output_file = file.replace("ingested_", "validated_")
        df.to_csv(output_file, index=False)

        validated_files.append(output_file)
        write_log(f"Validated file saved at {output_file}")

    context["ti"].xcom_push(key="validated_files", value=validated_files)


def transform_data(**context):
    files = context["ti"].xcom_pull(key="validated_files")
    processed_files = []

    for file in files:
        df = pd.read_csv(file)

        df.columns = [c.lower() for c in df.columns]

        if "price" in df.columns and "discount" in df.columns:
            df["final_price"] = df["price"] - df["discount"]
            write_log(f"Derived final_price column in {file}")

        output_file = os.path.join(
            PROCESSED_DIR,
            f"processed_{os.path.basename(file)}"
        )

        df.to_csv(output_file, index=False)
        processed_files.append(output_file)

        write_log(f"Processed file saved at {output_file}")

    context["ti"].xcom_push(key="processed_files", value=processed_files)


def export_data(**context):
    files = context["ti"].xcom_pull(key="processed_files")

    for file in files:
        download_csv = os.path.join(DOWNLOAD_DIR, os.path.basename(file))
        shutil.copy(file, download_csv)
        write_log(f"CSV copied to Downloads: {download_csv}")

    download_log = os.path.join(DOWNLOAD_DIR, "pipeline.log")
    shutil.copy(LOG_FILE, download_log)

    write_log("Pipeline completed successfully")


with DAG(
    dag_id="local_data_pipeline_dag",
    default_args=default_args,
    description="Local CSV ETL pipeline (no combining, logs + Windows download)",
    start_date=datetime(2025, 12, 19),
    schedule_interval="*/30 * * * *",
    catchup=False,
    tags=["local", "csv", "etl"],
) as dag:

    check_file = PythonOperator(
        task_id="check_file_exists",
        python_callable=check_file_exists,
    )

    ingest = PythonOperator(
        task_id="data_ingestion",
        python_callable=ingest_data,
    )

    validate = PythonOperator(
        task_id="data_validation",
        python_callable=validate_data,
    )

    transform = PythonOperator(
        task_id="data_transformation",
        python_callable=transform_data,
    )

    export = PythonOperator(
        task_id="data_export",
        python_callable=export_data,
    )

    check_file >> ingest >> validate >> transform >> export

