import os
import sys

import urllib3
from kafka.admin import KafkaAdminClient
from minio import Minio
from minio.error import S3Error

if sys.argv[1] == "kafka":
    for broker in ("kafka1:9092", "kafka2:9093"):
        admin = KafkaAdminClient(bootstrap_servers=broker, request_timeout_ms=8000)
        try:
            if len(admin.describe_cluster()["brokers"]) < 2:
                sys.exit("Kafka ainda não registrou os dois brokers.")
        finally:
            admin.close()
else:
    cliente = Minio("minio:9000", os.environ["MINIO_ACCESS_KEY"],
                    os.environ["MINIO_SECRET_KEY"], secure=False,
                    http_client=urllib3.PoolManager(timeout=urllib3.Timeout(connect=4, read=30), retries=False))
    bucket, objeto = "air-quality", "airquality.csv"
    existe = cliente.bucket_exists(bucket)
    if sys.argv[1] == "minio":
        sys.exit(0)
    if existe:
        try:
            if cliente.stat_object(bucket, objeto).size == 0:
                sys.exit("O CSV no MinIO está vazio.")
            sys.exit(0)
        except S3Error as erro:
            if erro.code not in ("NoSuchKey", "NoSuchObject"):
                raise
    if sys.argv[1] != "preparar" or not os.path.isfile("/entrada.csv") or not os.path.getsize("/entrada.csv"):
        sys.exit("Objeto air-quality/airquality.csv ausente. Configure CSV_LOCAL com a base original.")
    if not existe:
        cliente.make_bucket(bucket)
    cliente.fput_object(bucket, objeto, "/entrada.csv")
