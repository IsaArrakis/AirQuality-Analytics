#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/scripts/servicos.sh"
for grupo in minio kafka mongodb airflow api streamlit; do
    resolver "$grupo"
    echo "$grupo ($COMPOSE_PRINCIPAL)"
    executar_compose ps -a
done
