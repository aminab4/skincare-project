from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, concat_ws

spark = SparkSession.builder.appName("ControleProduitsSuspects").getOrCreate()

df = spark.read.parquet("/app/data/work/catalogue_final")

df = df.withColumn(
    "nom_recherche",
    lower(concat_ws(" ", col("produit"), col("marque")))
)

regles = {
    "creme_hydratante":
        "serum|sérum|toner|tonique|huile|oil|corps|body|"
        "nettoyant|demaquillant|démaquillant|masque|gommage|"
        "eau florale|highlighter|autobronzant|apres-soleil|après-soleil",

    "gel_nettoyant":
        "corps|body|hydratant|moisturizer|crème de jour|"
        "creme de jour|serum|sérum|écran solaire|spf",

    "ecran_solaire":
        "corps|body|apres-soleil|après-soleil|after sun|"
        "autobronzant|bronzant"
}

colonnes = [
    "type_recommandation",
    "categorie",
    "sous_categorie",
    "marque",
    "produit",
    "prix_min"
]

for categorie, mots in regles.items():
    print("\n======================================")
    print("CATEGORIE :", categorie)
    print("======================================")

    suspects = df.filter(
        (col("type_recommandation") == categorie) &
        col("nom_recherche").rlike(mots)
    )

    print("Nombre de produits à vérifier :", suspects.count())

    suspects.select(*colonnes).show(200, truncate=False)

spark.stop()
