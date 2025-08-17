Guia rápido para rodar (assumindo Docker Desktop instalado):

1. docker compose up --build -d
2. acessar Airflow em http://localhost:8080 (login: airflow / airflow)
3. ativar e rodar o DAG steam_ingest
4. abrir Streamlit em http://localhost:8501
5. telegram bot enviará alertas automaticamente
