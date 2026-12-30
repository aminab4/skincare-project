from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    regexp_replace,
    row_number,
    round as spark_round
)
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("GenerationRoutinesSkincare") \
    .getOrCreate()

INPUT = "/app/data/work/catalogue_final_corrige"
OUTPUT = "/app/data/work/routines"

print("\n===== LECTURE DU CATALOGUE =====")

df = spark.read.parquet(INPUT)

# Conversion du prix texte en nombre
df = df.withColumn(
    "prix_num",
    regexp_replace(trim(col("prix_min")), ",", ".").cast("decimal(10,2)")
)

# Conservation des produits principaux avec informations nécessaires
df = df.filter(
    col("niveau_recommandation") == "principal"
).filter(
    col("prix_num").isNotNull() &
    (col("prix_num") > 0) &
    col("gtin14").isNotNull() &
    col("produit").isNotNull()
)

# Fonction pour sélectionner les 30 produits les moins chers
def preparer_categorie(type_produit, prefixe):

    categorie = df.filter(
        col("type_recommandation") == type_produit
    )

    fenetre = Window.orderBy(
        col("prix_num").asc(),
        col("gtin14").asc()
    )

    categorie = categorie.withColumn(
        "rang",
        row_number().over(fenetre)
    ).filter(
        col("rang") <= 30
    )

    return categorie.select(
        col("gtin14").alias(prefixe + "_gtin"),
        col("produit").alias(prefixe + "_produit"),
        col("marque").alias(prefixe + "_marque"),
        col("prix_num").alias(prefixe + "_prix")
    )

print("\n===== SELECTION DES PRODUITS =====")

nettoyants = preparer_categorie("gel_nettoyant", "nettoyant")
hydratants = preparer_categorie("creme_hydratante", "hydratant")
solaires = preparer_categorie("ecran_solaire", "solaire")

print("Nettoyants retenus :", nettoyants.count())
print("Hydratants retenus :", hydratants.count())
print("Solaires retenus :", solaires.count())

print("\n===== GENERATION DES ROUTINES =====")

# Combinaisons des trois catégories
routines = nettoyants.crossJoin(hydratants).crossJoin(solaires)

# Éviter qu'un même produit soit utilisé plusieurs fois
routines = routines.filter(
    (col("nettoyant_gtin") != col("hydratant_gtin")) &
    (col("nettoyant_gtin") != col("solaire_gtin")) &
    (col("hydratant_gtin") != col("solaire_gtin"))
)

# Calcul du coût total
routines = routines.withColumn(
    "prix_total",
    spark_round(
        col("nettoyant_prix") +
        col("hydratant_prix") +
        col("solaire_prix"),
        2
    )
)

# Identifiant de chaque routine
routines = routines.withColumn(
    "routine_id",
    row_number().over(Window.orderBy(col("prix_total").asc()))
)

print("\n===== RESULTAT =====")

print("Nombre total de routines :", routines.count())

routines.orderBy(
    col("prix_total").asc()
).show(10, truncate=False)

print("\n===== ENREGISTREMENT PARQUET =====")

routines.write \
    .mode("overwrite") \
    .parquet(OUTPUT)

print("Routines enregistrees dans :", OUTPUT)

spark.stop()

