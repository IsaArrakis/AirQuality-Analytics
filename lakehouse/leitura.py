"""Leitura das cinco tabelas por snapshot do Delta, inclusive no MinIO."""
import base64
import math
import os
from collections import Counter
from datetime import date, datetime, timezone
from enum import Enum
from functools import lru_cache
from urllib.parse import urlsplit

import pyarrow.dataset as ds
from pyarrow import fs
from deltalake import DeltaTable


class Tabela(str, Enum):
    registros = "registros"
    medicoes = "medicoes"
    indicadores = "indicadores"
    qualidade = "qualidade"
    alertas = "alertas"


CAMADAS = {
    Tabela.registros: "bronze",
    Tabela.medicoes: "silver",
    Tabela.indicadores: "gold",
    Tabela.qualidade: "gold",
    Tabela.alertas: "gold",
}
BASE = "s3://air-quality/lakehouse"
POLUENTES = ("co", "no2", "nox", "benzeno")


class VersaoInexistente(ValueError):
    pass


def abrir(tabela: Tabela, versao=None):
    caminho = f"{BASE}/{CAMADAS[tabela]}/{tabela.value}"
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    if not os.getenv("MINIO_ACCESS_KEY") or not os.getenv("MINIO_SECRET_KEY"):
        raise OSError("Credenciais de leitura do MinIO indisponíveis.")
    opcoes = {
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": str(endpoint.startswith("http://")).lower(),
        "AWS_ACCESS_KEY_ID": os.environ["MINIO_ACCESS_KEY"],
        "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_SECRET_KEY"],
    }
    delta = DeltaTable(caminho, storage_options=opcoes)
    if versao is not None:
        if not 0 <= versao <= delta.version():
            raise VersaoInexistente(f"Versão {versao} inexistente em {tabela.value}.")
        if versao != delta.version():
            delta.load_as_version(versao)
    return delta


@lru_cache(maxsize=1)
def armazenamento():
    endpoint = urlsplit(os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
    return fs.S3FileSystem(access_key=os.environ["MINIO_ACCESS_KEY"],
                           secret_key=os.environ["MINIO_SECRET_KEY"],
                           endpoint_override=endpoint.netloc, scheme=endpoint.scheme, region="us-east-1")


def dados_da_versao(delta):
    # O log escolhe os fragmentos. O cliente S3 nativo evita callbacks Python
    # de leitura em segundo plano durante o encerramento de tarefas do Airflow.
    uri = urlsplit(delta.table_uri)
    raiz = fs.SubTreeFileSystem(uri.netloc + uri.path, armazenamento())
    return delta.to_pyarrow_dataset(filesystem=raiz)


def resumo(tabela, delta):
    return {"tabela": tabela.value, "camada": CAMADAS[tabela],
            "versao": delta.version(), "registros": dados_da_versao(delta).count_rows()}


def historico(delta):
    return [
        {"versao": h["version"], "gravado_em": datetime.fromtimestamp(
            h["timestamp"] / 1000, timezone.utc), "operacao": h["operation"],
         "parametros": h.get("operationParameters", {}), "metricas": h.get("operationMetrics", {})}
        for h in delta.history()
    ]


def serializar(valor):
    if isinstance(valor, bytes):
        return base64.b64encode(valor).decode("ascii")
    if isinstance(valor, (datetime, date)):
        return valor.isoformat()
    if isinstance(valor, float) and not math.isfinite(valor):
        return None
    return valor


def linhas(delta, busca="", poluente=None):
    dataset = dados_da_versao(delta)
    filtro = None
    if poluente:
        filtro = ds.field("poluente") == poluente
    termo = busca.strip().casefold()
    for lote in dataset.to_batches(filter=filtro, batch_size=1024, use_threads=False):
        for linha in lote.to_pylist():
            registro = {k: serializar(v) for k, v in linha.items()}
            if not termo or any(termo in str(v).casefold() for v in registro.values() if v is not None):
                yield registro


def diferenca(a, b):
    return {"origem": a, "destino": b, "diferenca": b - a, "diferenca_absoluta": abs(b - a),
            "percentual": 100 * (b - a) / a if a else None}


def comparar(tabela, origem, destino):
    a, b = abrir(tabela, origem), abrir(tabela, destino)
    totais = diferenca(dados_da_versao(a).count_rows(), dados_da_versao(b).count_rows())
    poluentes = {}
    if tabela == Tabela.alertas:
        def contar(delta):
            contagens = Counter()
            for lote in dados_da_versao(delta).to_batches(columns=["poluente"]):
                contagens.update(lote.column(0).to_pylist())
            return contagens
        antes, depois = contar(a), contar(b)
        poluentes = {p: diferenca(antes[p], depois[p]) for p in sorted(antes.keys() | depois.keys())}
    return {"tabela": tabela.value, "versao_origem": origem, "versao_destino": destino,
            **totais, "por_poluente": poluentes}
