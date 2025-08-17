import os, pandas as pd
from sqlalchemy import create_engine
import streamlit as st

st.set_page_config(page_title="Steam Price Watcher", layout="wide")
st.title("🎮 Steam Price Watcher")

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
DB_NAME = os.getenv("DB_NAME", "steam")

engine = create_engine(f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}")

st.sidebar.header("Filtros (exemplo)")
min_discount = st.sidebar.slider("Desconto mínimo (%)", 0, 90, 20)

try:
    top = pd.read_sql("SELECT * FROM analytics.mart_top_discounts ORDER BY discount_pct DESC LIMIT 50", engine)
    st.subheader("🔥 Top descontos (hoje)")
    st.dataframe(top, use_container_width=True)
except Exception as e:
    st.warning("Ainda não há dados. Rode o DAG no Airflow e/ou dbt build.")
    st.code(str(e))
