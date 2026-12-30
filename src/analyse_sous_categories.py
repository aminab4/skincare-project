from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("AnalyseSousCategories").getOrCreate()

df = spark.read.parquet(
    "/app/data/work/joined/catalogue_enriched"
)

print("\n===== SOUS-CATEGORIES DES SOINS DU VISAGE =====")

df.filter(
    F.col("categorie") == "Soins du visage"
).groupBy(
    "sous_categorie"
).count().orderBy(
    F.desc("count")
).show(100, truncate=False)

print("\n===== SOUS-CATEGORIES DE LA PROTECTION SOLAIRE =====")

df.filter(
    F.col("categorie") == "Protection solaire"
).groupBy(
    "sous_categorie"
).count().orderBy(
    F.desc("count")
).show(100, truncate=False)

print("\n===== EXEMPLES DE PRODUITS =====")

df.filter(
    F.col("categorie").isin("Soins du visage", "Protection solaire")
).select(
    "categorie",
    "sous_categorie",
    "marque",
    "produit",
    "prix_min"
).show(100, truncate=False)

spark.stop()
