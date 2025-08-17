from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import os
import json
import psycopg2
from psycopg2.extras import Json

DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "1234")
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_NAME = os.getenv("DB_NAME", "steam")
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "")
CHEAPSHARK_KEY = os.getenv("CHEAPSHARK_KEY", "")

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1)
}

# list of app_ids to fetch (start with a small list for tests)
DEFAULT_APPIDS = [570, 730, 440]  # Dota2, CS:GO, Team Fortress 2

def fetch_one_app(app_id):
    # Steam store endpoint that returns price_overview
    url = f"https://store.steampowered.com/api/appdetails?appids={app_id}&cc=us&l=en"
    resp = requests.get(url, timeout=30)
    if resp.status_code != 200:
        raise Exception(f"Steam API error {resp.status_code} for {app_id}")
    payload = resp.json()
    if str(app_id) not in payload or not payload[str(app_id)]["success"]:
        return None
    return payload[str(app_id)]["data"]

def fetch_all(**context):
    appids = os.getenv("STEAM_APPIDS", None)
    if appids:
        try:
            app_list = [int(x.strip()) for x in appids.split(",")]
        except:
            app_list = DEFAULT_APPIDS
    else:
        app_list = DEFAULT_APPIDS

    conn = psycopg2.connect(host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS steam_data (
            app_id INT PRIMARY KEY,
            data JSONB,
            fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)

    for app_id in app_list:
        try:
            data = fetch_one_app(app_id)
            if data is None:
                # Try CheapShark fallback (optional)
                # skip if no data
                continue
            cur.execute("""
                INSERT INTO steam_data (app_id, data)
                VALUES (%s, %s)
                ON CONFLICT (app_id) DO UPDATE SET data = EXCLUDED.data, fetched_at = CURRENT_TIMESTAMP;
            """, (app_id, Json(data)))
            print(f"Saved {app_id}")
        except Exception as e:
            print(f"Error fetching {app_id}: {e}")

    conn.commit()
    cur.close()
    conn.close()

with DAG(
    dag_id="dag_fetch_steam_data",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    default_args=DEFAULT_ARGS,
    catchup=False
) as dag:
    t = PythonOperator(
        task_id="fetch_all_apps",
        python_callable=fetch_all,
        provide_context=True
    )
