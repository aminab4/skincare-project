from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. Initialisation de Spark
spark = SparkSession.builder \
    .appName("AnalyseProduitsRoutine") \
    .getOrCreate()

# 2. Lecture du catalogue enrichi
df = spark.read.parquet(
    "/app/data/work/joined/catalogue_enriched"
)

# 3. Définition des catégories à analyser
groupes = {
    "GEL NETTOYANT": (
        (F.col("categorie") == "Soins du visage") &
        (F.col("sous_categorie") == "Nettoyants et démaquillants")
    ),

    "CREME HYDRATANTE": (
        (F.col("categorie") == "Soins du visage") &
        (F.col("sous_categorie") == "Crèmes hydratantes")
    ),

    "ECRAN SOLAIRE VISAGE": (
        (F.col("categorie") == "Protection solaire") &
        (F.col("sous_categorie") == "Visage")
    ),

    "SERUMS": (
        (F.col("categorie") == "Soins du visage") &
        (F.col("sous_categorie") == "Sérums")
    ),

    "ANTI-IMPERFECTIONS": (
        (F.col("categorie") == "Soins du visage") &
        (F.col("sous_categorie") == "Anti-imperfections")
    ),

    "ANTI-TACHES": (
        (F.col("categorie") == "Soins du visage") &
        (F.col("sous_categorie") == "Soins anti-taches")
    ),

    "SOINS DES LEVRES": (
        (F.col("categorie") == "Soins du visage") &
        (F.col("sous_categorie") == "Soins des lèvres")
    ),

    "ANTI-AGE": (
        (F.col("categorie") == "Soins du visage") &
        (F.col("sous_categorie") == "Soins anti-âge")
    )
}

# 4. Colonnes à afficher
colonnes = [
    "marque",
    "produit",
    "sous_categorie",
    "prix_min",
    "prix_median",
    "gtin14",
    "openbeauty_product_name",
    "ingredients_text"
]

print("\n======================================")
print(" ANALYSE DES PRODUITS POUR LA ROUTINE")
print("======================================")

# 5. Analyse de chaque catégorie
for nom, condition in groupes.items():

    candidats = df.filter(condition)

    print("\n======================================")
    print(f"CATEGORIE : {nom}")
    print("======================================")

    # Nombre total de produits
    print("Nombre total de produits :", candidats.count())

    # Exemples de produits
    print("\nExemples de produits :")

    candidats.select(*colonnes).show(
        10,
        truncate=False
    )

    # Qualité des informations
    print("\nQualite des informations :")

    candidats.agg(
        F.count("*").alias("total_produits"),

        F.sum(
            F.when(
                F.col("prix_min").isNotNull(), 1
            ).otherwise(0)
        ).alias("avec_prix"),

        F.sum(
            F.when(
                F.col("openbeauty_product_name").isNotNull(), 1
            ).otherwise(0)
        ).alias("correspondances_openbeauty"),

        F.sum(
            F.when(
                F.col("ingredients_text").isNotNull() &
                (F.trim(F.col("ingredients_text")) != ""),
                1
            ).otherwise(0)
        ).alias("avec_ingredients")

    ).show(truncate=False)

# 6. Arrêt de Spark
spark.stop()
