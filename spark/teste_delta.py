
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AirQuality-Delta-Teste")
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

destino = "s3a://air-quality/lakehouse_teste/compatibilidade/"

dados = spark.createDataFrame(
    [(1, "CO", 2.5), (2, "NO2", 108.0)],
    ["id", "poluente", "valor"]
)

dados.write.format("delta").mode("overwrite").save(destino)

resultado = spark.read.format("delta").load(destino)

resultado.show()

assert resultado.count() == 2

spark.sql(
    f"DESCRIBE HISTORY delta.`{destino}`"
).select("version", "timestamp", "operation").show()

print("=" * 50)
print("DELTA LAKE VALIDADO COM SUCESSO!")
print("=" * 50)

spark.stop()
