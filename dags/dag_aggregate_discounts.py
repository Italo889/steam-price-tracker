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

def aggregate_discounts():
    conn = psycopg2.connect(host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD)
    cur = conn.cursor()

    # create schema + table with the expected columns
    cur.execute("""
        CREATE SCHEMA IF NOT EXISTS analytics;
        CREATE TABLE IF NOT EXISTS analytics.mart_top_discounts (
            app_id INT PRIMARY KEY,
            original_price NUMERIC,
            discount_price NUMERIC,
            discount_pct NUMERIC,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)

    # truncate to refresh
    cur.execute("TRUNCATE TABLE analytics.mart_top_discounts;")

    # insert calculating discount_pct safely
    cur.execute("""
        INSERT INTO analytics.mart_top_discounts (app_id, original_price, discount_price, discount_pct)
        SELECT
            sd.app_id,
            NULLIF((sd.data->'price_overview'->>'initial')::NUMERIC, 0) AS original_price,
            NULLIF((sd.data->'price_overview'->>'final')::NUMERIC, 0) AS discount_price,
            CASE
                WHEN (sd.data->'price_overview'->>'initial')::NUMERIC IS NULL THEN NULL
                WHEN (sd.data->'price_overview'->>'initial')::NUMERIC = 0 THEN 0
                ELSE
                    ROUND(
                        (( (sd.data->'price_overview'->>'initial')::NUMERIC - (sd.data->'price_overview'->>'final')::NUMERIC )
                        / (sd.data->'price_overview'->>'initial')::NUMERIC) * 100
                    , 2)
            END AS discount_pct
        FROM steam_data sd
        WHERE sd.data->'price_overview' IS NOT NULL
    """)
    conn.commit()
    cur.close()
    conn.close()
    print("Aggregated discounts inserted")

with DAG(
    dag_id="dag_aggregate_discounts",
    start_date=datetime(2024,1,1),
    schedule_interval="@daily",
    default_args=DEFAULT_ARGS,
    catchup=False
) as dag:
    t = PythonOperator(
        task_id="aggregate_discounts",
        python_callable=aggregate_discounts
    )
