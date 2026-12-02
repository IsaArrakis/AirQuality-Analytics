"""Valida uma execução completa e publica a Gold no MongoDB standalone."""
import argparse
import hashlib
import json
import math
import os
import re
from collections import Counter
from datetime import date, datetime, time
from urllib.parse import urlsplit
from uuid import uuid4

from bson import BSON
from minio import Minio
from pymongo import ASCENDING, MongoClient
from pyarrow import types

from lakehouse.leitura import BASE, CAMADAS, POLUENTES, Tabela, abrir, dados_da_versao

GOLD = ("indicadores", "qualidade", "alertas")
ATIVA = "lakehouse_snapshot"
CHAVES = {"indicadores": ["dia"], "qualidade": [], "alertas": ["poluente", "timestamp"]}
ESQUEMAS = {
    "indicadores": {"dia": types.is_date, "total_medicoes": types.is_integer,
                    **dict.fromkeys(("co_medio", "co_maximo", "no2_medio", "nox_medio",
                                    "temperatura_media", "temperatura_maxima", "temperatura_minima",
                                    "umidade_media"), types.is_floating)},
    "qualidade": dict.fromkeys(("co_ausente", "no2_ausente", "temperatura_ausente", "umidade_ausente",
                               "registros_recebidos", "registros_processados", "registros_descartados",
                               "horarios_repetidos"), types.is_integer),
    "alertas": {"timestamp": types.is_timestamp, "poluente": types.is_string,
                "valor": types.is_floating, "limite": types.is_floating, "alerta": types.is_string},
}


def manifesto(execucao):
    if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,248}", execucao):
        raise ValueError("Identificador da execução inválido.")
    endpoint = urlsplit(os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
    cliente = Minio(endpoint.netloc, os.environ["MINIO_ACCESS_KEY"], os.environ["MINIO_SECRET_KEY"],
                    secure=endpoint.scheme == "https")
    resposta = cliente.get_object("air-quality", f"lakehouse/_execucoes/{execucao}.json")
    try:
        m = json.loads(resposta.read())
    finally:
        resposta.close()
        resposta.release_conn()
    caminhos = {f"{camada}/{t.value}" for t, camada in CAMADAS.items()}
    if (m["execucao"] != execucao or not re.fullmatch(r"[a-f0-9]{32}", m["tentativa"])
            or set(m["tabelas"]) != caminhos):
        raise ValueError("Manifesto inválido ou incompleto.")
    return m


def validar_gold(nome, delta):
    dados = dados_da_versao(delta).to_table(use_threads=False)
    esperado = ESQUEMAS[nome]
    if set(dados.column_names) != esperado.keys() or any(
        not predicado(dados.schema.field(campo).type) for campo, predicado in esperado.items()
    ):
        raise ValueError(f"{nome}: esquema Delta incompatível.")
    registros = dados.to_pylist()
    chaves = set()
    for r in registros:
        for campo, valor in r.items():
            if valor is None and nome == "indicadores" and campo not in ("dia", "total_medicoes"):
                continue  # Dia inteiro sem medições válidas desta variável.
            if valor is None or (isinstance(valor, float) and not math.isfinite(valor)):
                raise ValueError(f"{nome}: valor inválido em {campo}.")
            if isinstance(valor, date) and not isinstance(valor, datetime):
                r[campo] = datetime.combine(valor, time.min)
        chave = tuple(r[c] for c in CHAVES[nome])
        if chave in chaves:
            raise ValueError(f"{nome}: chave analítica duplicada.")
        chaves.add(chave)
        if nome == "alertas" and (r["poluente"] not in POLUENTES or r["valor"] <= r["limite"]):
            raise ValueError("Alerta incompatível com o P95.")
        if nome == "indicadores" and r["total_medicoes"] <= 0:
            raise ValueError("Indicador sem medições.")
        if nome == "qualidade" and min(r.values()) < 0:
            raise ValueError("Contagem negativa no relatório.")
    return registros


def ler_execucao(m):
    gold = {}
    totais = {}
    for t, camada in CAMADAS.items():
        ref = m["tabelas"][f"{camada}/{t.value}"]
        if type(ref["versao"]) is not int or type(ref["registros"]) is not int:
            raise ValueError("Manifesto sem versão ou contagem válida.")
        delta = abrir(t, ref["versao"])
        commit = next((h for h in delta.history() if h["version"] == ref["versao"]), {})
        if commit.get("userMetadata") != m["tentativa"]:
            raise ValueError(f"{t.value}: commit de outra tentativa.")
        if camada == "gold":
            gold[t.value] = validar_gold(t.value, delta)
            total = len(gold[t.value])
        else:
            total = dados_da_versao(delta).count_rows()
        if total != ref["registros"]:
            raise ValueError(f"{t.value}: quantidade divergente do manifesto.")
        totais[t.value] = total

    if totais["qualidade"] != 1 or not totais["medicoes"]:
        raise ValueError("Relatório de qualidade ou medições ausentes.")
    q = gold["qualidade"][0]
    if (q["registros_recebidos"] != totais["registros"]
            or q["registros_processados"] != totais["medicoes"]
            or q["registros_descartados"] != totais["registros"] - totais["medicoes"]
            or sum(i["total_medicoes"] for i in gold["indicadores"]) != totais["medicoes"]):
        raise ValueError("Divergência entre Bronze, Silver e Gold.")
    return gold


def assinaturas(registros):
    # BSON distingue inteiros, double, null, strings e datas e normaliza datas para ms UTC.
    return Counter(hashlib.sha256(BSON.encode(dict(sorted(r.items())))).digest() for r in registros)


def pipeline_view(nome):
    return [{"$match": {"__tabela": nome}}, {"$unset": "__tabela"}]


def publicar(db, gold, m, aceitar_diferencas=False):
    nomes = (*GOLD, "lakehouse_origem")
    existentes = {c["name"]: c for c in db.list_collections()}
    if ATIVA in existentes and (existentes[ATIVA]["type"] != "collection" or
                                not db[ATIVA].find_one({"__tabela": "lakehouse_origem", "origem": BASE})):
        raise ValueError(f"{db.name}.{ATIVA} já existe e não pertence a esta carga.")
    for nome in nomes:
        info = existentes.get(nome, {})
        if info.get("type") == "view" and info["options"] != {
            "viewOn": ATIVA, "pipeline": pipeline_view(nome)
        }:
            raise ValueError(f"{db.name}.{nome} já tem uma view incompatível.")
        if info.get("type") == "collection" and f"{nome}_pre_delta" in existentes:
            raise ValueError(f"Backup de {nome} já existe. Verifique a migração anterior.")

    temporaria = db.create_collection(f"_carga_{uuid4().hex}")
    try:
        divergentes = []
        for nome in GOLD:
            filtro = {"__tabela": nome}
            chaves = ["__tabela", *CHAVES[nome]]
            temporaria.create_index([(k, ASCENDING) for k in chaves], unique=True,
                                    partialFilterExpression=filtro, name=f"unico_{nome}")
            if gold[nome]:
                temporaria.insert_many([dict(r, **filtro) for r in gold[nome]])
            gravado = temporaria.find(filtro, {"_id": 0, "__tabela": 0})
            esperado = assinaturas(gold[nome])
            if esperado != assinaturas(gravado):
                raise ValueError(f"{db.name}.{nome}: valores ou tipos BSON divergentes do Delta.")
            if existentes.get(nome, {}).get("type") == "collection":
                legado = assinaturas(db[nome].find({}, {"_id": 0}))
                if legado != esperado:
                    divergentes.append(nome)
                print(f"{db.name}.{nome} (legado → Delta): "
                      f"{sum((legado - esperado).values())} linhas apenas no legado, "
                      f"{sum((esperado - legado).values())} apenas no Delta.")
        if divergentes and not aceitar_diferencas:
            raise ValueError("Migração suspensa por diferenças no legado: " + ", ".join(divergentes))
        temporaria.create_index([("__tabela", 1), ("timestamp", 1)])
        temporaria.insert_one({"__tabela": "lakehouse_origem", "origem": BASE, **m})
        # Uma única troca de namespace publica as três coleções lógicas no MongoDB 7 standalone.
        temporaria.rename(ATIVA, dropTarget=True)
        for nome in nomes:
            info = existentes.get(nome, {})
            if info.get("type") == "view":
                continue
            if info.get("type") == "collection":
                db[nome].rename(f"{nome}_pre_delta")
            try:
                db.command("create", nome, viewOn=ATIVA, pipeline=pipeline_view(nome))
            except Exception:
                if info.get("type") == "collection" and nome not in db.list_collection_names():
                    db[f"{nome}_pre_delta"].rename(nome)
                raise
        for nome in GOLD:
            if assinaturas(db[nome].find({}, {"_id": 0})) != assinaturas(gold[nome]):
                raise ValueError(f"Falha ao conferir a view {db.name}.{nome}.")
            print(f"{db.name}.{nome}: {len(gold[nome])} registros conferidos.")
    finally:
        # Após rename o nome temporário já não existe. Nunca remove a coleção ativa.
        temporaria.drop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("acao", choices=["validar", "teste", "publicar"])
    parser.add_argument("--aceitar-diferencas-legado", action="store_true",
                        help="Autoriza a primeira migração após revisar divergências no legado.")
    args = parser.parse_args()
    m = manifesto(os.environ["KAFKA_TOPIC"])
    gold = ler_execucao(m)
    print(f"Execução {m['execucao']} validada: {m['tabelas']}")
    if args.acao == "validar":
        return
    with MongoClient(os.getenv("MONGO_URI", "mongodb://airquality-mongodb:27017/"),
                     serverSelectionTimeoutMS=5000) as mongo:
        publicar(mongo.airquality_delta_teste, gold, m, aceitar_diferencas=True)
        if args.acao == "publicar":
            publicar(mongo.airquality, gold, m, args.aceitar_diferencas_legado)


if __name__ == "__main__":
    main()
