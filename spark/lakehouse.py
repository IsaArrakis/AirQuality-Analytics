import json
import os
import re
from uuid import uuid4
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import MapType, StringType

TOPICO = os.environ["KAFKA_TOPIC"]
BASE = "s3a://air-quality/lakehouse"
if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,248}", TOPICO):
    raise ValueError("Nome de tópico inválido.")
ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
TENTATIVA = uuid4().hex
versoes = {}

spark = (
    SparkSession.builder
    .appName("AirQuality-Lakehouse")
    .config("spark.hadoop.fs.s3a.endpoint", ENDPOINT)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(ENDPOINT.startswith("https://")).lower())
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"
    )
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .config("spark.databricks.delta.properties.defaults.enableExpiredLogCleanup", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.databricks.delta.snapshotPartitions", "2")
    .config("spark.sql.ansi.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def salvar(nome, df, esperado=None):
    caminho = f"{BASE}/{nome}"

    # A tabela pode anteceder a configuração de retenção deste job.
    if spark._jvm.io.delta.tables.DeltaTable.isDeltaTable(spark._jsparkSession, caminho):
        propriedades = spark.sql(f"DESCRIBE DETAIL delta.`{caminho}`").first().properties
        if propriedades.get("delta.enableExpiredLogCleanup") != "false":
            spark.sql(f"ALTER TABLE delta.`{caminho}` SET TBLPROPERTIES "
                      "('delta.enableExpiredLogCleanup' = 'false')")

    (df.coalesce(1).write.format("delta").mode("overwrite")
     .option("userMetadata", TENTATIVA).save(caminho))
    commit = (spark.sql(f"DESCRIBE HISTORY delta.`{caminho}`")
              .where(F.col("userMetadata") == TENTATIVA).select("version").first())
    if commit is None:
        raise RuntimeError(f"Commit da tentativa não encontrado: {nome}")
    versao = commit.version
    resultado = spark.read.format("delta").option("versionAsOf", versao).load(caminho)
    total = resultado.count()
    if esperado is not None and total != esperado:
        raise RuntimeError(f"{nome}: esperado {esperado}, encontrado {total}")
    versoes[nome] = {"versao": versao, "registros": total}
    print(
        f"{nome}: {total} registros | versao {versao}",
        flush=True
    )

    return resultado


def executar():

    jvm = spark._jvm
    marcador = jvm.org.apache.hadoop.fs.Path(f"{BASE}/_execucoes/{TOPICO}.json")
    fs = marcador.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(marcador):
        print("Esta execução já possui um manifesto completo.", flush=True)
        return

    # CAMADA BRONZE

    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093"))
        .option("subscribe", TOPICO)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "true")
        .load()
        .select(
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_timestamp"),
            "timestampType",
            "key",
            "value",
            F.col("value").cast("string").alias("json_original")
        )
        .cache()
    )

    recebidos = raw.count()

    if recebidos == 0:
        raise RuntimeError("Topico sem registros.")

    bronze = salvar("bronze/registros", raw, recebidos)
    raw.unpersist()

    # CAMADA SILVER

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

    df = bronze.withColumn(
        "registro",
        F.from_json(
            "json_original",
            MapType(StringType(), StringType())
        )
    )

    df = df.select(*[
        F.col("registro").getItem(k).alias(v)
        for k, v in colunas.items()
    ])

    df = df.withColumn(
        "timestamp",
        F.try_to_timestamp(
            F.concat_ws(" ", "data", "hora"),
            F.lit("dd/MM/yyyy HH.mm.ss")
        )
    )

    for c in colunas.values():
        if c not in ("data", "hora"):

            df = df.withColumn(
                c,
                F.regexp_replace(F.col(c), ",", ".").cast("double")
            )

            df = df.withColumn(
                c,
                F.when(F.col(c) == -200, None).otherwise(F.col(c))
            )

    df = (
        df.filter(F.col("timestamp").isNotNull())
        .withColumn("ano", F.year("timestamp"))
        .withColumn("mes", F.month("timestamp"))
        .withColumn("hora_medicao", F.hour("timestamp"))
        .cache()
    )

    processados = df.count()

    if processados == 0:
        raise RuntimeError("Nenhum timestamp valido na Bronze.")

    silver = salvar("silver/medicoes", df, processados).cache()

    df.unpersist()

    # CAMADA GOLD - INDICADORES

    indicadores = (
        silver.withColumn("dia", F.to_date("timestamp"))
        .groupBy("dia")
        .agg(
            F.count("*").alias("total_medicoes"),
            F.avg("co").alias("co_medio"),
            F.max("co").alias("co_maximo"),
            F.avg("no2").alias("no2_medio"),
            F.avg("nox").alias("nox_medio"),
            F.avg("temperatura").alias("temperatura_media"),
            F.max("temperatura").alias("temperatura_maxima"),
            F.min("temperatura").alias("temperatura_minima"),
            F.avg("umidade_relativa").alias("umidade_media")
        )
    )

    dias = indicadores.count()

    gold = salvar("gold/indicadores", indicadores, dias)

    if gold.agg(F.sum("total_medicoes")).first()[0] != processados:
        raise RuntimeError("Divergencia entre Gold e Silver.")

    # CAMADA GOLD - QUALIDADE

    repetidos = (
        processados
        - silver.select("timestamp").distinct().count()
    )

    qualidade = silver.agg(*[
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias("umidade_ausente" if c == "umidade_relativa" else f"{c}_ausente")
        for c in [
            "co",
            "no2",
            "temperatura",
            "umidade_relativa"
        ]
    ])

    qualidade = (
        qualidade
        .withColumn("registros_recebidos", F.lit(recebidos))
        .withColumn("registros_processados", F.lit(processados))
        .withColumn(
            "registros_descartados",
            F.lit(recebidos - processados)
        )
        .withColumn("horarios_repetidos", F.lit(repetidos))
    )

    salvar("gold/qualidade", qualidade, 1)

    # CAMADA GOLD - ALERTAS

    alertas = None

    for poluente in ["co", "no2", "nox", "benzeno"]:

        percentil = silver.approxQuantile(
            poluente,
            [0.95],
            0.001
        )

        limite = percentil[0] if percentil else None

        eventos = (
            silver.filter(F.col(poluente) > F.lit(limite))
            .select(
                "timestamp",
                F.lit(poluente).alias("poluente"),
                F.col(poluente).alias("valor"),
                F.lit(limite).cast("double").alias("limite"),
                F.lit("Concentracao elevada").alias("alerta")
            )
        )

        if alertas is None:
            alertas = eventos
        else:
            alertas = alertas.unionByName(eventos)

    alertas = alertas.cache()

    eventos_total = alertas.count()

    salvar("gold/alertas", alertas, eventos_total)

    alertas.unpersist()
    silver.unpersist()

    manifesto = {"execucao": TOPICO, "tentativa": TENTATIVA, "tabelas": versoes}
    # No S3A, o objeto só fica visível ao concluir o upload no close.
    stream = fs.create(marcador, False)
    stream.write(bytearray(json.dumps(manifesto).encode("utf-8")))
    stream.close()

    print("=" * 60)
    print(f"KAFKA: {TOPICO}")
    print(f"BRONZE: {recebidos} registros")
    print(f"SILVER: {processados} registros")
    print(f"GOLD: {dias} indicadores diarios")
    print(f"GOLD: {eventos_total} alertas")
    print("LAKEHOUSE DELTA CONCLUIDO COM SUCESSO!")
    print("=" * 60)


try:
    executar()
finally:
    spark.stop()
