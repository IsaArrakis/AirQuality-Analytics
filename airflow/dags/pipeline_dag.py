
import os

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

TOPICO = "sensor_raw_{{ ts_nodash }}_{{ logical_date.microsecond }}"

MINIO_USER = os.environ["MINIO_ACCESS_KEY"]
MINIO_PASSWORD = os.environ["MINIO_SECRET_KEY"]

config = {
    "docker_url": "unix:///var/run/docker.sock",
    "api_version": "auto",
    "network_mode": "mybridge",
    "mount_tmp_dir": False,
    "auto_remove": "force",
}

with DAG(
    dag_id="airquality_pipeline",
    description="Pipeline de qualidade do ar",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "airquality",
        "retries": 0,
        "execution_timeout": timedelta(minutes=30)
    },
    tags=["bigdata", "kafka", "spark", "minio"]
) as dag:

    criar_topico = DockerOperator(
        task_id="criar_topico",
        image="airquality-producer:latest",
        environment={"KAFKA_TOPIC": TOPICO},
        command=["python", "-c", """
import os
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

admin = KafkaAdminClient(
    bootstrap_servers=["kafka1:9092", "kafka2:9093"]
)

try:
    admin.create_topics([
        NewTopic(
            name=os.environ["KAFKA_TOPIC"],
            num_partitions=1,
            replication_factor=1
        )
    ])
except TopicAlreadyExistsError:
    print("Topico ja existe.")

admin.close()
print("Topico Kafka disponivel.")
"""],
        **config
    )

    ingerir_dados = DockerOperator(
        task_id="ingerir_dados",
        image="airquality-producer:latest",
        environment={"KAFKA_TOPIC": TOPICO},
        private_environment={
            "MINIO_ACCESS_KEY": MINIO_USER,
            "MINIO_SECRET_KEY": MINIO_PASSWORD
        },
        **config
    )

    processar_dados = DockerOperator(
        task_id="processar_dados",
        image="airquality-spark:latest",
        environment={"KAFKA_TOPIC": TOPICO},
        private_environment={
            "AWS_ACCESS_KEY_ID": MINIO_USER,
            "AWS_SECRET_ACCESS_KEY": MINIO_PASSWORD
        },
        mounts=[
            Mount(
                source="airquality-spark-ivy",
                target="/root/.ivy2",
                type="volume"
            )
        ],
        **config
    )

    validar_saida = DockerOperator(
        task_id="validar_saida",
        image="airquality-producer:latest",
        private_environment={
            "MINIO_ACCESS_KEY": MINIO_USER,
            "MINIO_SECRET_KEY": MINIO_PASSWORD
        },
        command=["python", "-c", """
import os
from minio import Minio

client = Minio(
    "minio:9000",
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=False
)

arquivos = [
    obj.object_name
    for obj in client.list_objects(
        "air-quality",
        prefix="processed/",
        recursive=True
    )
]

assert any(a.endswith(".parquet") for a in arquivos)
assert "processed/_SUCCESS" in arquivos

print("VALIDACAO CONCLUIDA COM SUCESSO!")

for arquivo in arquivos:
    print(arquivo)
"""],
        **config
    )

    
    carregar_mongodb = DockerOperator(
        task_id="carregar_mongodb",
        image="airquality-mongo-loader:latest",
        private_environment={
            "MINIO_ACCESS_KEY": MINIO_USER,
            "MINIO_SECRET_KEY": MINIO_PASSWORD
        },
        **config
    )

    processar_lakehouse = DockerOperator(
        task_id="processar_lakehouse",
        image="airquality-lakehouse:latest",
        environment={"KAFKA_TOPIC": TOPICO},
        private_environment={
            "AWS_ACCESS_KEY_ID": MINIO_USER,
            "AWS_SECRET_ACCESS_KEY": MINIO_PASSWORD
        },
        mounts=[
            Mount(
                source="airquality-spark-ivy",
                target="/root/.ivy2",
                type="volume"
            )
        ],
        **config
    )

    criar_topico >> ingerir_dados >> processar_dados >> processar_lakehouse >> validar_saida >> carregar_mongodb

