import streamlit as st
import psycopg2
import os
import pandas as pd

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "1234")
DB_NAME = os.getenv("DB_NAME", "steam")

st.set_page_config(page_title="Steam Price Watcher", layout="wide")
st.title("🎮 Steam Price Watcher")

try:
    conn = psycopg2.connect(host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD)
    df = pd.read_sql("SELECT * FROM analytics.mart_top_discounts ORDER BY discount_pct DESC NULLS LAST LIMIT 50", conn)
    conn.close()
except Exception as e:
    st.error("Erro ao conectar ao banco: " + str(e))
    st.stop()

if df.empty:
    st.info("Ainda não há dados. Rode o DAG no Airflow e/ou dbt build.")
else:
    # preencher nulos com - ou 0 para visualização
    df_display = df.copy()
    df_display[['original_price','discount_price','discount_pct']] = df_display[['original_price','discount_price','discount_pct']].fillna('—')
    st.dataframe(df_display)
