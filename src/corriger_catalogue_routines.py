from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, concat_ws

spark = SparkSession.builder \
    .appName("CorrectionCatalogueRoutines") \
    .getOrCreate()

INPUT = "/app/data/work/catalogue_final"
OUTPUT = "/app/data/work/catalogue_final_corrige"

print("\n===== LECTURE DU CATALOGUE ORIGINAL =====")

df = spark.read.parquet(INPUT)

print("Nombre initial de produits :", df.count())

df = df.withColumn(
    "nom_recherche",
    lower(concat_ws(" ", col("produit"), col("marque")))
)

# 1. Crèmes hydratantes : retirer les produits
# clairement destinés à d'autres usages.
motif_hydratant = (
    r"serum|sérum|toner|tonique|huile|"
    r"(^|[^a-z])oil([^a-z]|$)|"
    r"corps|body|highlighter|autobronzant|"
    r"apres-soleil|après-soleil|"
    r"eau florale|nettoyant|demaquillant|démaquillant"
)

# Exceptions : ces produits contiennent "oil" dans leur nom,
# mais sont présentés comme des soins hydratants.
exceptions_hydratant = (
    r"oil free ultra moisturizing lotion|"
    r"oil control moisturizing cream"
)

hydratants = df.filter(
    (col("type_recommandation") == "creme_hydratante") &
    (
        ~col("nom_recherche").rlike(motif_hydratant) |
        col("nom_recherche").rlike(exceptions_hydratant)
    )
)

# 2. Nettoyants : retirer la CC crème SPF50 de Payot.
nettoyants = df.filter(
    (col("type_recommandation") == "gel_nettoyant") &
    ~col("nom_recherche").rlike(r"payot.*cc.*spf|cc.*spf.*payot")
)

# 3. Protection solaire visage : retirer les autobronzants.
solaires = df.filter(
    (col("type_recommandation") == "ecran_solaire") &
    ~col("nom_recherche").rlike(
        r"autobronzant|auto-bronzant|bronzant|corps|body|apres-soleil|après-soleil"
    )
)

# Conserver les autres catégories du catalogue.
autres = df.filter(
    ~col("type_recommandation").isin(
        "creme_hydratante",
        "gel_nettoyant",
        "ecran_solaire"
    )
)

corrige = (
    hydratants
    .unionByName(nettoyants)
    .unionByName(solaire := solaires)
    .unionByName(autres)
    .drop("nom_recherche")
)

print("\n===== COMPTAGE APRES CORRECTION =====")

print("Crèmes hydratantes :", hydratants.count())
print("Nettoyants :", nettoyants.count())
print("Protections solaires :", solaires.count())

print("\n===== CATALOGUE CORRIGE =====")

print("Nombre total de produits :", corrige.count())

corrige.groupBy("type_recommandation") \
    .count() \
    .orderBy("type_recommandation") \
    .show(truncate=False)

print("\n===== ENREGISTREMENT =====")

corrige.write.mode("overwrite").parquet(OUTPUT)

print("Catalogue corrigé enregistré dans :", OUTPUT)

spark.stop()
