
from pyspark.sql import functions as F


def gerar_alertas(df):

    poluentes = ["co", "no2", "nox", "benzeno"]

    alertas = None

    for poluente in poluentes:

        percentil = df.approxQuantile(
            poluente,
            [0.95],
            0.001
        )

        limite = percentil[0] if percentil else None

        eventos = (
            df.filter(F.col(poluente) > F.lit(limite))
            .select(
                F.col("timestamp"),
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

    alertas.coalesce(1).write.mode(
        "overwrite"
    ).parquet(
        "s3a://air-quality/gold/alertas/"
    )

    print("=" * 50)
    print("SISTEMA DE ALERTAS EXECUTADO COM SUCESSO!")
    print(f"Total de alertas: {alertas.count()}")
    print("=" * 50)

    alertas.groupBy("poluente").count().show()

    alertas.show(10, truncate=False)

    alertas.unpersist()

