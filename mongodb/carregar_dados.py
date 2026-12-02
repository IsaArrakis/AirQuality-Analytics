
import os
import io
from datetime import date, datetime, time
from minio import Minio
from pymongo import MongoClient
import pyarrow.parquet as pq

minio = Minio(
    "minio:9000",
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=False
)

mongo = MongoClient(
    "mongodb://airquality-mongodb:27017/"
)

db = mongo["airquality"]

for nome in ["indicadores", "qualidade", "alertas"]:

    registros = []

    arquivos = minio.list_objects(
        "air-quality",
        prefix=f"gold/{nome}/",
        recursive=True
    )

    encontrou_parquet = False

    for arquivo in arquivos:

        if not arquivo.object_name.endswith(".parquet"):
            continue

        encontrou_parquet = True

        resposta = minio.get_object(
            "air-quality",
            arquivo.object_name
        )

        try:
            dados = resposta.read()
        finally:
            resposta.close()
            resposta.release_conn()

        tabela = pq.read_table(io.BytesIO(dados))
        registros.extend(tabela.to_pylist())

    if not encontrou_parquet:
        raise RuntimeError(f"Parquet nao encontrado: {nome}")

    for registro in registros:
        for chave, valor in registro.items():
            if isinstance(valor, date) and not isinstance(valor, datetime):
                registro[chave] = datetime.combine(valor, time.min)

    colecao = db[nome]

    # Atualiza os resultados sem acumular duplicatas
    colecao.delete_many({})

    if registros:
        colecao.insert_many(registros)

    print(f"{nome}: {colecao.count_documents({})} documentos")

mongo.close()

print("INTEGRACAO COM MONGODB CONCLUIDA!")
