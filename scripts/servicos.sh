# Funções dos scripts na raiz. Requer Bash e Docker Compose v2.
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
if [[ -f .env ]]; then
    set -a
    source ./.env
    set +a
fi
export DOCKER_GID="${DOCKER_GID:-$(stat -c '%g' /var/run/docker.sock)}"
: "${MINIO_ACCESS_KEY:?Preencha MINIO_ACCESS_KEY no .env}"
: "${MINIO_SECRET_KEY:?Preencha MINIO_SECRET_KEY no .env}"
export MINIO_ACCESS_KEY MINIO_SECRET_KEY

# Reaproveita os arquivos e o nome de projeto gravados pelo Compose nos
# contêineres existentes, inclusive parados. O nome determina os volumes.
resolver() {
    local grupo=$1 servico=$1 arquivo projeto diretorio id candidatos
    local -a arquivos
    case "$grupo" in
        kafka) servico=kafka1; arquivo=${KAFKA_COMPOSE:-"$ROOT/infra/kafka/compose.yaml"} ;;
        minio) arquivo=${MINIO_COMPOSE:-"$ROOT/infra/minio/compose.yaml"} ;;
        *) arquivo="$ROOT/$grupo/docker-compose.yml" ;;
    esac
    candidatos=$(docker ps -aq --filter "label=com.docker.compose.service=$servico")
    local encontrado=''
    for id in $candidatos; do
        if [[ $(docker inspect -f '{{if index .NetworkSettings.Networks "mybridge"}}sim{{end}}' "$id") == sim ]]; then
            [[ -z $encontrado ]] || { echo "Mais de um serviço $servico em mybridge." >&2; return 1; }
            encontrado=$id
        fi
    done
    if [[ -n $encontrado ]]; then
        projeto=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$encontrado")
        diretorio=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' "$encontrado")
        local config
        config=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project.config_files"}}' "$encontrado")
        IFS=, read -ra arquivos <<< "$config"
        if [[ $grupo == kafka && -n ${KAFKA_COMPOSE:-} || $grupo == minio && -n ${MINIO_COMPOSE:-} ]]; then
            arquivos=("$arquivo")
            diretorio=$(dirname "$arquivo")
        fi
    else
        arquivos=("$arquivo")
        diretorio=$(dirname "$arquivo")
        local variavel="${grupo^^}_PROJETO"
        projeto=${!variavel:-$(basename "$diretorio")}
    fi
    # O override de autenticação deve acompanhar o Compose do Airflow.
    if [[ $grupo == airflow && " ${arquivos[*]} " != *"docker-compose.auth.yml "* ]]; then
        arquivos+=("$ROOT/airflow/docker-compose.auth.yml")
    fi
    COMANDO=(docker compose --project-directory "$diretorio" -p "$projeto")
    for arquivo in "${arquivos[@]}"; do
        [[ -f $arquivo ]] || { echo "Compose de $grupo ausente: $arquivo ($projeto)" >&2; return 1; }
        COMANDO+=(-f "$arquivo")
    done
    COMPOSE_PRINCIPAL=${arquivos[0]}
    COMPOSE_DIRETORIO=$diretorio
}
executar_compose() (
    cd "$COMPOSE_DIRETORIO" && "${COMANDO[@]}" "$@"
)
compose() {
    local grupo=$1
    shift
    resolver "$grupo" || return 1
    executar_compose "$@"
}
aguardar() {
    local nome=$1 prazo=$((SECONDS + ${ESPERA_SEGUNDOS:-180}))
    shift
    until "$@" >/dev/null 2>&1; do
        if (( SECONDS >= prazo )); then
            echo "Tempo excedido aguardando $nome." >&2
            "$@" >&2 || return 1
            break
        fi
        sleep 3
    done
    echo "$nome disponível."
}
sondar() {
    docker run --rm -i --network mybridge -e MINIO_ACCESS_KEY -e MINIO_SECRET_KEY \
        airquality-producer:latest python - "$1" < "$ROOT/scripts/sondar.py"
}
