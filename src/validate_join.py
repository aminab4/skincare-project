from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ValidateJoin").getOrCreate()

catalogue = spark.read.parquet(
    "/app/data/work/joined/catalogue_enriched"
)

ingredients = spark.read.parquet(
    "/app/data/work/joined/detail_ingredients"
)

print("\n===== CONTROLE DU CATALOGUE =====")
print("Nombre de lignes :", catalogue.count())
print("Nombre de GTIN distincts :", catalogue.select("gtin14").distinct().count())

print("\n===== CONTROLE DES CORRESPONDANCES =====")
catalogue.groupBy(
    F.when(
        F.col("openbeauty_product_name").isNotNull(),
        "Correspondance"
    ).otherwise("Sans correspondance").alias("statut")
).count().show()

print("\n===== EXEMPLES DES PRODUITS CORRESPONDANTS =====")
catalogue.filter(
    F.col("openbeauty_product_name").isNotNull()
).select(
    "produit",
    "marque",
    "gtin",
    "prix_median",
    "openbeauty_product_name",
    "ingredients_text"
).show(10, truncate=False)

print("\n===== EXEMPLES DES PRODUITS NON CORRESPONDANTS =====")
catalogue.filter(
    F.col("openbeauty_product_name").isNull()
).select(
    "produit",
    "marque",
    "gtin"
).show(10, truncate=False)

print("\n===== DETAIL DES INGREDIENTS =====")
print("Nombre de lignes :", ingredients.count())
ingredients.show(10, truncate=False)

spark.stop()
