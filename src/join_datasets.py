from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("JoinSkincareDatasets").getOrCreate()

# 1. Lire les deux datasets
chooseme = (
    spark.read
    .option("header", True)
    .option("sep", ";")
    .option("encoding", "UTF-8")
    .csv("/app/data/raw/chooseme_2026-11-30.csv")
)

openbeauty = spark.read.parquet("/app/data/work/openbeauty/products.parquet")
ingredients = spark.read.parquet("/app/data/work/openbeauty/ingredients.parquet")

# 2. Normaliser les codes-barres au format GTIN-14
def normalize_gtin(column):
    digits = F.regexp_replace(F.trim(column), r"[^0-9]", "")
    return (
        F.when(
            F.length(digits).isin(8, 12, 13, 14),
            F.lpad(digits, 14, "0")
        )
        .otherwise(F.lit(None).cast("string"))
    )

chooseme = chooseme.withColumn("gtin14", normalize_gtin(F.col("gtin")))
openbeauty = openbeauty.withColumn("gtin14", normalize_gtin(F.col("gtin14")))
ingredients = ingredients.withColumn("gtin14", normalize_gtin(F.col("gtin14")))

# 3. Vérifier l'unicité des clés dans Open Beauty Facts
duplicates = (
    openbeauty
    .filter(F.col("gtin14").isNotNull())
    .groupBy("gtin14")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicates > 0:
    raise ValueError(
        f"Open Beauty Facts contient {duplicates} codes-barres dupliqués. "
        "La jointure doit être vérifiée avant de continuer."
    )

# 4. Préparer les colonnes Open Beauty Facts
openbeauty_selected = openbeauty.select(
    "gtin14",
    F.col("product_name").alias("openbeauty_product_name"),
    "brands",
    "categories",
    "ingredients_text",
    "ingredients_text_fr",
    "ingredients_text_en",
    "product_type"
)

# 5. Jointure gauche : conserver tous les produits ChooseMe
catalogue = chooseme.join(
    openbeauty_selected,
    on="gtin14",
    how="left"
)

# 6. Créer le détail des ingrédients
ingredients_selected = ingredients.select(
    "gtin14",
    "ingredient_id",
    "ingredient_name",
    "ingredient_percent",
    "vegan",
    "vegetarian",
    "from_palm_oil"
)

detail_ingredients = chooseme.select(
    "gtin14", "produit", "marque", "categorie", "prix_min", "prix_median"
).join(
    ingredients_selected,
    on="gtin14",
    how="inner"
)

# 7. Calculer les statistiques de correspondance
total_chooseme = chooseme.count()
valid_keys = chooseme.filter(F.col("gtin14").isNotNull()).count()
matched = catalogue.filter(F.col("openbeauty_product_name").isNotNull()).count()
unmatched = catalogue.filter(F.col("openbeauty_product_name").isNull()).count()

print("\n===== RESULTATS DE LA JOINTURE =====")
print(f"Produits ChooseMe : {total_chooseme}")
print(f"Produits avec GTIN valide : {valid_keys}")
print(f"Produits correspondants : {matched}")
print(f"Produits sans correspondance : {unmatched}")

if total_chooseme > 0:
    print(f"Taux de correspondance : {matched / total_chooseme * 100:.2f}%")

print("\n===== EXEMPLES DU CATALOGUE ENRICHI =====")
catalogue.show(10, truncate=False)

print("\n===== EXEMPLES DES INGREDIENTS =====")
detail_ingredients.show(10, truncate=False)

# 8. Exporter les résultats en Parquet
catalogue.write.mode("overwrite").parquet(
    "/app/data/work/joined/catalogue_enriched"
)

detail_ingredients.write.mode("overwrite").parquet(
    "/app/data/work/joined/detail_ingredients"
)

print("\nExport terminé avec succès.")

spark.stop()
