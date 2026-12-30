from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, regexp_replace, when,
    count, sum as spark_sum
)

spark = SparkSession.builder \
    .appName("ControlePrixCatalogue") \
    .getOrCreate()

INPUT = "/app/data/work/catalogue_final"

df = spark.read.parquet(INPUT)

# Conversion des prix texte en nombres
df = df.withColumn(
    "prix_min_num",
    regexp_replace(trim(col("prix_min")), ",", ".").cast("double")
)

print("\n===== CONTROLE DES PRIX =====")

df.select(
    count("*").alias("total_produits"),
    spark_sum(
        when(col("prix_min_num").isNull(), 1).otherwise(0)
    ).alias("prix_absents_ou_invalides"),
    spark_sum(
        when(col("prix_min_num") <= 0, 1).otherwise(0)
    ).alias("prix_non_positifs"),
    spark_sum(
        when(col("prix_min_num") > 0, 1).otherwise(0)
    ).alias("prix_valides")
).show(truncate=False)

print("\n===== PRIX PAR CATEGORIE PRINCIPALE =====")

df.filter(
    col("niveau_recommandation") == "principal"
).groupBy(
    "type_recommandation"
).agg(
    count("*").alias("nombre_produits"),
    spark_sum(
        when(col("prix_min_num").isNull() | (col("prix_min_num") <= 0), 1)
        .otherwise(0)
    ).alias("prix_invalides")
).show(truncate=False)

print("\n===== EXEMPLES AVEC PRIX CONVERTI =====")

df.select(
    "produit",
    "type_recommandation",
    "prix_min",
    "prix_min_num"
).show(10, truncate=False)

spark.stop()
