from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AirQuality-TimeTravel")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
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
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.databricks.delta.snapshotPartitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

caminho = "s3a://air-quality/lakehouse/gold/alertas"

print("\nHISTORICO DE TRANSACOES")

spark.sql(
    f"DESCRIBE HISTORY delta.`{caminho}`"
).select("version", "timestamp", "operation").show()

for versao in [0, 1]:

    dados = (
        spark.read.format("delta")
        .option("versionAsOf", versao)
        .load(caminho)
    )

    print(f"\nVERSAO {versao}: {dados.count()} ALERTAS")

    dados.groupBy("poluente").count().orderBy("poluente").show()

print("TIME TRAVEL VALIDADO COM SUCESSO!")

spark.stop()
