from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import json
import os

RAW_DIR = "/root/airflow_project/raw"
TMP_FILE = "/tmp/data.pkl"

CLEAN_DIR = "/mnt/c/Users/Admin/Downloads/airflow_clean"
SCHEMA_DIR = "/mnt/c/Users/Admin/Downloads/airflow_schema"

SCHEMA_DIFF = f"{SCHEMA_DIR}/schema_diff.json"

TARGET_SCHEMA = [
    "order_id",
    "customer_id",
    "store_id",
    "category",
    "product_name",
    "quantity",
    "quantity_bucket",
    "revenue",
    "sales_amount",
    "payment_method",
    "sales_channel",
    "order_status"
]

def extract_and_clean():
    os.makedirs(SCHEMA_DIR, exist_ok=True)

    sales_files = [
        f for f in os.listdir(RAW_DIR)
        if f.lower().startswith("sales") and f.endswith(".csv")
    ]

    if not sales_files:
        raise FileNotFoundError("No sales CSV files found in RAW_DIR")

    dfs = []
    for file in sales_files:
        df = pd.read_csv(os.path.join(RAW_DIR, file))
        df = df.dropna(how="all")  
        dfs.append(df)

    final_df = pd.concat(dfs, ignore_index=True, sort=False)
    final_df.to_pickle(TMP_FILE)

    print(f"✓ Extracted {len(sales_files)} sales files")
    print(f"✓ Rows: {len(final_df)} | Columns: {len(final_df.columns)}")

def schema_drift_check():
    df = pd.read_pickle(TMP_FILE)

    current_schema = {c: str(t) for c, t in zip(df.columns, df.dtypes)}

    if os.path.exists(SCHEMA_DIFF):
        with open(SCHEMA_DIFF, "r") as f:
            old_schema = json.load(f).get("current_schema", {})

        added = list(set(current_schema) - set(old_schema))
        removed = list(set(old_schema) - set(current_schema))

        changed = {}
        for col in set(current_schema).intersection(old_schema):
            if current_schema[col] != old_schema[col]:
                changed[col] = {
                    "old": old_schema[col],
                    "new": current_schema[col]
                }
    else:
        added, removed, changed = [], [], {}

    diff = {
        "current_schema": current_schema,
        "added_columns": added,
        "removed_columns": removed,
        "changed_datatypes": changed
    }

    with open(SCHEMA_DIFF, "w") as f:
        json.dump(diff, f, indent=4)

    print("✓ Schema drift check completed")

def harmonize_schema():
    df = pd.read_pickle(TMP_FILE)

    for col in TARGET_SCHEMA:
        if col not in df.columns:
            df[col] = None

    df = df[TARGET_SCHEMA]
    df.to_pickle(TMP_FILE)

    print("✓ Schema harmonized")
def load_data():
    os.makedirs(CLEAN_DIR, exist_ok=True)

    df = pd.read_pickle(TMP_FILE)
    df.to_csv(f"{CLEAN_DIR}/sales_harmonized.csv", index=False)

    print(f"✓ Final cleaned file saved to {CLEAN_DIR}")

default_args = {"retries": 1}

with DAG(
    dag_id="schema_drift_sales",
    start_date=datetime(2024, 1, 1),
    schedule_interval="*/30 * * * *",
    catchup=False,
    default_args=default_args,
    tags=["sales", "schema-drift", "etl"]
) as dag:

    extract = PythonOperator(
        task_id="extract_and_clean",
        python_callable=extract_and_clean
    )

    schema_check = PythonOperator(
        task_id="schema_drift_check",
        python_callable=schema_drift_check
    )

    harmonize = PythonOperator(
        task_id="harmonize_schema",
        python_callable=harmonize_schema
    )

    load = PythonOperator(
        task_id="load_data",
        python_callable=load_data
    )

    extract >> schema_check >> harmonize >> load












































