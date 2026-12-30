from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc

spark = SparkSession.builder.appName("AuditCategories").getOrCreate()

path = "/app/data/work/catalogue_final"

df = spark.read.parquet(path)

print("\n========== SCHEMA ==========")
df.printSchema()

print("\n========== NOMBRE DE PRODUITS PAR CATEGORIE ==========")
df.groupBy("type_recommandation") \
  .agg(count("*").alias("nombre_produits")) \
  .orderBy(desc("nombre_produits")) \
  .show(truncate=False)

print("\n========== PRODUITS DES 3 CATEGORIES PRINCIPALES ==========")

colonnes = [
    c for c in [
        "type_recommandation",
        "categorie",
        "sous_categorie",
        "marque",
        "produit",
        "prix_min",
        "categories"
    ] if c in df.columns
]

df.filter(
    col("type_recommandation").isin(
        "gel_nettoyant",
        "creme_hydratante",
        "ecran_solaire"
    )
).select(*colonnes) \
 .orderBy("type_recommandation", "marque", "produit") \
 .show(300, truncate=False)

spark.stop()
