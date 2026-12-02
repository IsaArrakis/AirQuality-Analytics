from alertas import gerar_alertas

from pyspark.sql import functions as F


def gerar_gold(spark, df, total_original, total_processado):

    # Indicadores diarios
    indicadores = (
        df.withColumn("dia", F.to_date("timestamp"))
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
        .orderBy("dia")
    )

    # Identificacao de horarios repetidos
    repetidos = (
        total_processado
        - df.select("timestamp").distinct().count()
    )

    # Monitoramento da qualidade dos dados
    qualidade = df.agg(
        F.count(F.when(F.col("co").isNull(), 1))
        .alias("co_ausente"),

        F.count(F.when(F.col("no2").isNull(), 1))
        .alias("no2_ausente"),

        F.count(F.when(F.col("temperatura").isNull(), 1))
        .alias("temperatura_ausente"),

        F.count(F.when(F.col("umidade_relativa").isNull(), 1))
        .alias("umidade_ausente")
    )

    qualidade = (
        qualidade
        .withColumn("registros_recebidos", F.lit(total_original))
        .withColumn("registros_processados", F.lit(total_processado))
        .withColumn(
            "registros_descartados",
            F.lit(total_original - total_processado)
        )
        .withColumn("horarios_repetidos", F.lit(repetidos))
    )

    # Salvar os indicadores no MinIO
    indicadores.coalesce(1).write.mode(
        "overwrite"
    ).parquet(
        "s3a://air-quality/gold/indicadores/"
    )

    # Salvar o relatorio de qualidade
    qualidade.coalesce(1).write.mode(
        "overwrite"
    ).parquet(
        "s3a://air-quality/gold/qualidade/"
    )

    gerar_alertas(df)

    print("CAMADA GOLD CRIADA COM SUCESSO!")

    indicadores.show(10, truncate=False)
    qualidade.show(truncate=False)
