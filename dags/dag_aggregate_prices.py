from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2
import os

DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "1234")
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_NAME = os.getenv("DB_NAME", "steam")

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1)
}

def aggregate_prices():
    conn = psycopg2.connect(host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS steam_prices_summary (
            app_id INT PRIMARY KEY,
            min_price NUMERIC,
            max_price NUMERIC,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)
    cur.execute("TRUNCATE TABLE steam_prices_summary;")
    cur.execute("""
        INSERT INTO steam_prices_summary (app_id, min_price, max_price)
        SELECT app_id,
               MIN((data->'price_overview'->>'final')::NUMERIC),
               MAX((data->'price_overview'->>'final')::NUMERIC)
        FROM steam_data
        WHERE data->'price_overview' IS NOT NULL
        GROUP BY app_id;
    """)
    conn.commit()
    cur.close()
    conn.close()
    print("Prices aggregated")

with DAG(
    dag_id="dag_aggregate_prices",
    start_date=datetime(2024,1,1),
    schedule_interval="@daily",
    default_args=DEFAULT_ARGS,
    catchup=False
) as dag:
    t = PythonOperator(
        task_id="aggregate_prices",
        python_callable=aggregate_prices
    )
