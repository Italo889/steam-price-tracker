from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import psycopg2
import os
import json  # IMPORTANTE: estava faltando!

# Variáveis de ambiente
STEAM_API_KEY = os.getenv("STEAM_API_KEY", "735D52C991A12F613A19C884FE607235")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "1234")
DB_HOST = os.getenv("DB_HOST", "postgres")
DB_NAME = os.getenv("DB_NAME", "steam")

def fetch_steam_data():
    app_id = 570  # Dota 2
    url = f"https://api.steampowered.com/ISteamUserStats/GetSchemaForGame/v2/?key={STEAM_API_KEY}&appid={app_id}"
    response = requests.get(url)

    if response.status_code != 200:
        raise Exception(f"Erro ao acessar API Steam: {response.status_code}, {response.text}")

    data = response.json()

    conn = psycopg2.connect(
        host=DB_HOST,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS steam_data (
            app_id INT PRIMARY KEY,
            data JSONB,
            fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    cur.execute("""
        INSERT INTO steam_data (app_id, data)
        VALUES (%s, %s)
        ON CONFLICT (app_id) 
        DO UPDATE SET data = EXCLUDED.data, fetched_at = CURRENT_TIMESTAMP
    """, (app_id, json.dumps(data)))

    conn.commit()
    cur.close()
    conn.close()
    print("✅ Dados da Steam salvos no Postgres!")

with DAG(
    dag_id="dag_fetch_steam_data",
    start_date=datetime(2024, 1, 1),  # evitar datas futuras
    schedule_interval="@daily",
    catchup=False
) as dag:
    task_fetch = PythonOperator(
        task_id="fetch_steam_data",
        python_callable=fetch_steam_data
    )
