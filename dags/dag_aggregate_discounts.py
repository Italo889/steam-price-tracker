from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import psycopg2
import os

DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "1234")
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_NAME = os.getenv("DB_NAME", "steam")

def aggregate_discounts():
    conn = psycopg2.connect(
        host=DB_HOST,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )
    cur = conn.cursor()

    # Cria schema e tabela se não existirem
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

    # Limpa a tabela antes de inserir
    cur.execute("TRUNCATE TABLE analytics.mart_top_discounts")

    # Insere dados calculando o desconto
    cur.execute("""
        INSERT INTO analytics.mart_top_discounts (app_id, original_price, discount_price, discount_pct)
        SELECT
            app_id,
            (data->'game'->'price_overview'->>'initial')::NUMERIC AS original_price,
            (data->'game'->'price_overview'->>'final')::NUMERIC AS discount_price,
            ((data->'game'->'price_overview'->>'initial')::NUMERIC - (data->'game'->'price_overview'->>'final')::NUMERIC) 
                / (data->'game'->'price_overview'->>'initial')::NUMERIC * 100 AS discount_pct
        FROM steam_data
        WHERE (data->'game'->'price_overview'->>'initial') IS NOT NULL
          AND (data->'game'->'price_overview'->>'final') IS NOT NULL
    """)

    conn.commit()
    cur.close()
    conn.close()
    print("✅ Dados agregados e descontos calculados em analytics.mart_top_discounts!")

with DAG(
    dag_id="dag_aggregate_discounts",
    start_date=datetime(2025, 8, 16),
    schedule_interval="@daily",
    catchup=False
) as dag:
    task_aggregate = PythonOperator(
        task_id="aggregate_discounts",
        python_callable=aggregate_discounts
    )
