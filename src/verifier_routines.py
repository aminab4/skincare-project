from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    count,
    min as spark_min,
    max as spark_max,
    avg,
    col
)

spark = SparkSession.builder \
    .appName("VerificationRoutines") \
    .getOrCreate()

INPUT = "/app/data/work/routines"

df = spark.read.parquet(INPUT)

print("\n===== NOMBRE DE ROUTINES =====")
print("Total :", df.count())

print("\n===== STATISTIQUES DES PRIX =====")
df.select(
    spark_min("prix_total").alias("prix_minimum"),
    spark_max("prix_total").alias("prix_maximum"),
    avg("prix_total").alias("prix_moyen")
).show(truncate=False)

print("\n===== 10 ROUTINES LES MOINS CHERES =====")
df.orderBy(
    col("prix_total").asc()
).show(10, truncate=False)

print("\n===== 10 ROUTINES LES PLUS CHERES =====")
df.orderBy(
    col("prix_total").desc()
).show(10, truncate=False)

print("\n===== VERIFICATION DES GTIN =====")

doublons = df.filter(
    (col("nettoyant_gtin") == col("hydratant_gtin")) |
    (col("nettoyant_gtin") == col("solaire_gtin")) |
    (col("hydratant_gtin") == col("solaire_gtin"))
).count()

print("Routines avec GTIN répétés :", doublons)

spark.stop()
