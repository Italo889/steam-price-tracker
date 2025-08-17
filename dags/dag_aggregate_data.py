from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import psycopg2
import os

# Ajuste para Docker: valores padrão caso as variáveis de ambiente não existam
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "1234")  # use a senha que você configurou
DB_HOST = os.getenv("DB_HOST", "postgres")     # o nome do container do Postgres
DB_NAME = os.getenv("DB_NAME", "steam")        # nome do banco correto

def aggregate_prices():
    conn = psycopg2.connect(
        host=DB_HOST,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )
    cur = conn.cursor()

    # Cria a tabela se não existir
    cur.execute("""
        CREATE TABLE IF NOT EXISTS steam_prices_summary (
            app_id INT PRIMARY KEY,
            min_price NUMERIC,
            max_price NUMERIC,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # Limpa antes de inserir dados atualizados
    cur.execute("TRUNCATE steam_prices_summary")

    # Agregação
    cur.execute("""
        INSERT INTO steam_prices_summary (app_id, min_price, max_price)
        SELECT 
            app_id, 
            MIN((data->'price_overview'->>'final')::NUMERIC) as min_price,
            MAX((data->'price_overview'->>'final')::NUMERIC) as max_price
        FROM steam_data
        GROUP BY app_id
    """)

    conn.commit()
    cur.close()
    conn.close()
    print("✅ Dados agregados salvos!")

with DAG(
    dag_id="dag_aggregate_data",
    start_date=datetime(2025, 8, 16),
    schedule_interval="@daily",
    catchup=False
) as dag:
    task_aggregate = PythonOperator(
        task_id="aggregate_prices",
        python_callable=aggregate_prices
    )
