#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/scripts/servicos.sh"
[[ $# == 0 || ( $# == 1 && $1 == --executar-dag ) ]] || { echo "Uso: ./test.sh [--executar-dag]" >&2; exit 2; }
sondar kafka
sondar csv
docker exec airquality-mongodb mongosh --quiet --eval 'db.adminCommand({ping:1})'
docker exec airquality-airflow python /opt/airquality/saude.py
curl -fsS --max-time 10 "${STREAMLIT_URL:-http://localhost:8501}/_stcore/health"
if [[ ${1:-} == --executar-dag ]]; then
    execucao="teste_$(date -u +%Y%m%dT%H%M%S)_$$"
    docker exec airquality-airflow airflow dags unpause airquality_pipeline
    docker exec airquality-airflow airflow dags trigger airquality_pipeline --run-id "$execucao"
    docker exec -i airquality-airflow python - "$execucao" < scripts/conferir_dag.py
fi
python3 -m unittest discover -s tests -v
