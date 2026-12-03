#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/scripts/servicos.sh"
[[ $# == 0 || ( $# == 1 && $1 == --incluir-infra-externa ) ]] || { echo "Uso: ./stop.sh [--incluir-infra-externa]" >&2; exit 2; }
for grupo in streamlit api airflow mongodb kafka minio; do
    resolver "$grupo"
    if [[ $grupo == kafka || $grupo == minio ]]; then
        if [[ $(realpath "$COMPOSE_PRINCIPAL") != "$ROOT/infra/$grupo/compose.yaml" && ${1:-} != --incluir-infra-externa ]]; then
            echo "$grupo externo continua disponível ($COMPOSE_PRINCIPAL)."
            continue
        fi
    fi
    if [[ $grupo == kafka ]]; then
        executar_compose stop kafka2 kafka1 zookeeper
    else
        executar_compose stop "$grupo"
    fi
done
