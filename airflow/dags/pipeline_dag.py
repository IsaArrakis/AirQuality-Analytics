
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

    def tarefa_delta(task_id, acao):
        return DockerOperator(
            task_id=task_id,
            image="airquality-mongo-delta:latest",
            environment={"KAFKA_TOPIC": TOPICO},
            private_environment={
                "MINIO_ACCESS_KEY": MINIO_USER,
                "MINIO_SECRET_KEY": MINIO_PASSWORD,
                "MONGO_URI": os.getenv("MONGO_URI", "mongodb://airquality-mongodb:27017/"),
            },
            command=[acao],
            **config
        )

    validar_saida = tarefa_delta("validar_saida", "validar")
    carregar_mongodb = tarefa_delta("carregar_mongodb", "publicar")

    criar_topico >> ingerir_dados >> processar_lakehouse >> validar_saida >> carregar_mongodb
