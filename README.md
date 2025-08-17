Steam Price Watcher
Resumo rápido:
- docker-compose.yml para Postgres, Airflow (webserver+scheduler), dbt, streamlit
- DAGs: steam_ingest (ingest + dbt build), steam_alerts (alerts)
- services/scraper.py com helpers para Steam + CheapShark
- dbt models (staging + marts)
- streamlit dashboard
- telegram bot script
