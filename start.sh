#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/scripts/servicos.sh"

[[ $# == 0 || ( $# == 1 && $1 == --sem-build ) ]] || { echo "Uso: ./start.sh [--sem-build]" >&2; exit 2; }
build=(--build)
if [[ ${1:-} == --sem-build ]]; then
    build=(--no-build)
fi

# Valida todos os caminhos antes de iniciar qualquer serviço.
for grupo in minio kafka mongodb airflow api streamlit; do
    resolver "$grupo"
    executar_compose config -q
    echo "$grupo usa $COMPOSE_PRINCIPAL"
done
df -h "$ROOT"
docker network inspect mybridge >/dev/null 2>&1 || docker network create mybridge
if [[ ${1:-} == --sem-build ]]; then
    for imagem in airquality-producer airquality-lakehouse airquality-mongo-delta; do
        docker image inspect "$imagem:latest" >/dev/null
    done
else
    docker build -t airquality-producer:latest producer
    docker image inspect airquality-spark:latest >/dev/null 2>&1 || docker build -t airquality-spark:latest spark
    docker build -t airquality-lakehouse:latest -f spark/Dockerfile.lakehouse spark
    docker build -t airquality-mongo-delta:latest -f mongodb/Dockerfile.delta .
fi

compose minio up -d minio
aguardar MinIO sondar minio
entrada=()
if [[ -n ${CSV_LOCAL:-} && -f $CSV_LOCAL ]]; then
    entrada=(--mount "type=bind,src=$(realpath "$CSV_LOCAL"),dst=/entrada.csv,readonly")
fi
docker run --rm -i --network mybridge -e MINIO_ACCESS_KEY -e MINIO_SECRET_KEY \
    "${entrada[@]}" airquality-producer:latest python - preparar < scripts/sondar.py
compose kafka up -d zookeeper kafka1 kafka2
aguardar Kafka sondar kafka
compose mongodb up -d mongodb
aguardar MongoDB docker exec airquality-mongodb mongosh --quiet --eval 'db.adminCommand({ping:1})'
compose airflow up -d "${build[@]}" airflow
aguardar Airflow docker exec airquality-airflow python /opt/airquality/saude.py
aguardar "DAG airquality_pipeline" docker exec airquality-airflow python -c '
from airflow.models import DagModel
dag = DagModel.get_current("airquality_pipeline")
raise SystemExit(0 if dag and dag.is_active and not dag.has_import_errors else 1)'
compose api up -d "${build[@]}" api
aguardar FastAPI curl -fsS --max-time 8 "${AIRQUALITY_API_URL:-http://localhost:8000}/health"
compose streamlit up -d "${build[@]}" streamlit
aguardar Streamlit curl -fsS --max-time 8 "${STREAMLIT_URL:-http://localhost:8501}/_stcore/health"
