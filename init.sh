#!/bin/bash
set -e

echo "🚀 Iniciando setup do Steam Price Tracker..."

# 1️⃣ Parar e remover containers antigos
echo "🛑 Parando containers antigos..."
docker compose down -v

# 2️⃣ Construir e iniciar containers em segundo plano
echo "📦 Construindo e iniciando containers..."
docker compose up --build -d

# 3️⃣ Aguardar Postgres ficar pronto
echo "⏳ Aguardando Postgres..."
until docker exec -it steam-price-tracker-postgres-1 pg_isready -U "$POSTGRES_USER"; do
  sleep 2
done
echo "✅ Postgres pronto!"

# 4️⃣ Inicializar Airflow DB e criar usuário admin
echo "🔧 Inicializando Airflow..."
docker exec -it steam-price-tracker-airflow-webserver-1 airflow db init

echo "👤 Criando usuário admin do Airflow..."
docker exec -it steam-price-tracker-airflow-webserver-1 airflow users create \
  --username admin \
  --password admin \
  --firstname Airflow \
  --lastname Admin \
  --role Admin \
  --email admin@example.com || true

# 5️⃣ Confirmar que Airflow webserver e scheduler estão rodando
echo "⏳ Aguardando Airflow subir..."
sleep 10

echo "✅ Airflow webserver e scheduler devem estar ativos!"
docker compose ps

# 6️⃣ Mensagem final
echo "🎉 Setup completo! Acesse:"
echo "Airflow: http://localhost:8080"
echo "Streamlit: http://localhost:8501"
