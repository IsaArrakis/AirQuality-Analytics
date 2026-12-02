
import csv
import json
import io
import os

from urllib.parse import urlsplit

from minio import Minio
from kafka import KafkaProducer

# Conexao com o MinIO
endpoint = urlsplit(os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
minio_client = Minio(
    endpoint.netloc,
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=endpoint.scheme == "https"
)

# Conexao com o Kafka
producer = KafkaProducer(
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093").split(","),
    value_serializer=lambda x: json.dumps(x).encode("utf-8"),
    acks="all"
)

bucket = "air-quality"
arquivo = "airquality.csv"
topico = os.getenv("KAFKA_TOPIC", "sensor_raw")

# Buscar o CSV no MinIO
response = minio_client.get_object(bucket, arquivo)

try:
    conteudo = response.read().decode("utf-8-sig")
finally:
    response.close()
    response.release_conn()

# Ler os registros do CSV
reader = csv.DictReader(
    io.StringIO(conteudo),
    delimiter=";"
)

envios = []

# Enviar cada registro para o Kafka
for linha in reader:

    registro = {
        k: v for k, v in linha.items() if k
    }

    if not any(registro.values()):
        continue

    envios.append(producer.send(topico, value=registro))

# Confirmar o recebimento das mensagens
producer.flush()

for envio in envios:
    envio.get(timeout=30)

producer.close()

print("Ingestao concluida com sucesso!")
print(f"Total de registros enviados: {len(envios)}")
