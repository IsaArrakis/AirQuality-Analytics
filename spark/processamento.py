from analises import gerar_gold
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

# Configuracao do Spark e do MinIO
spark = (
    SparkSession.builder
    .appName("AirQuality-Processing")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"
    )
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.ansi.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Leitura dos dados do Kafka
dados = (
    spark.read
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        "kafka1:9092,kafka2:9093"
    )
    .option("subscribe", os.getenv("KAFKA_TOPIC", "sensor_raw"))
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

total_original = dados.count()

# Interpretacao das mensagens JSON
df = dados.select(
    F.from_json(
        F.col("value").cast("string"),
        MapType(StringType(), StringType())
    ).alias("registro")
)

# Renomeacao das colunas
colunas = {
    "Date": "data",
    "Time": "hora",
    "CO": "co",
    "PT08.S1(CO)": "sensor_co",
    "NMHC(GT)": "nmhc",
    "C6H6": "benzeno",
    "PT08.S2(NMHC)": "sensor_nmhc",
    "NOx": "nox",
    "PT08.S3(NOx)": "sensor_nox",
    "NO2": "no2",
    "PT08.S4(NO2)": "sensor_no2",
    "PT08.S5(O3)": "sensor_o3",
    "Temperature": "temperatura",
    "Relative_Humidity": "umidade_relativa",
    "Absolute_Humidity": "umidade_absoluta"
}

df = df.select(*[
    F.col("registro").getItem(original).alias(novo)
    for original, novo in colunas.items()
])

# Conversao da data e hora
df = df.withColumn(
    "timestamp",
    F.try_to_timestamp(
        F.concat_ws(" ", F.col("data"), F.col("hora")),
        F.lit("dd/MM/yyyy HH.mm.ss")
    )
)

# Conversao dos valores numericos
for coluna in colunas.values():
    if coluna not in ["data", "hora"]:
        df = df.withColumn(
            coluna,
            F.regexp_replace(
                F.col(coluna), ",", "."
            ).cast("double")
        )

        # -200 representa uma medicao ausente
        df = df.withColumn(
            coluna,
            F.when(
                F.col(coluna) == -200, None
            ).otherwise(F.col(coluna))
        )

# Remocao de registros sem data valida
df = df.filter(F.col("timestamp").isNotNull())

# Criacao de colunas para analise
df = df.withColumn("ano", F.year("timestamp"))
df = df.withColumn("mes", F.month("timestamp"))
df = df.withColumn("hora_medicao", F.hour("timestamp"))

df = df.cache()
total_processado = df.count()

if total_processado == 0:
    raise RuntimeError("Nenhum registro valido encontrado.")

# Exibicao dos resultados
df.select(
    "timestamp",
    "temperatura",
    "co",
    "no2",
    "umidade_relativa"
).show(10, truncate=False)

df.printSchema()

# Armazenamento no MinIO
destino = "s3a://air-quality/processed/"

df.coalesce(1).write.mode("overwrite").parquet(destino)

# Validacao do arquivo armazenado
total_salvo = spark.read.parquet(destino).count()

if total_salvo != total_processado:
    raise RuntimeError("Divergencia na quantidade armazenada.")

print("=" * 50)
print("PROCESSAMENTO CONCLUIDO COM SUCESSO!")
print(f"Registros recebidos: {total_original}")
print(f"Registros processados: {total_processado}")
print(f"Registros descartados: {total_original - total_processado}")
print(f"Registros recuperados do MinIO: {total_salvo}")
print(f"Destino: {destino}")
print("=" * 50)

gerar_gold(spark, spark.read.parquet(destino), total_original, total_processado)

spark.stop()
