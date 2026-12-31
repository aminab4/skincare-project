from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def select_catalog(df):
    # 3. Définition des catégories principales et complémentaires
    condition = (
        (
            (F.col("categorie") == "Soins du visage") &
            (F.col("sous_categorie").isin(
                "Nettoyants et démaquillants",
                "Crèmes hydratantes",
                "Sérums",
                "Anti-imperfections",
                "Soins anti-taches",
                "Soins des lèvres",
                "Soins anti-âge"
            ))
        )
        |
        (
            (F.col("categorie") == "Protection solaire") &
            (F.col("sous_categorie") == "Visage")
        )
    )

    # 4. Filtrage des produits
    catalogue = df.filter(condition)

    # 5. Création du type de recommandation
    catalogue = catalogue.withColumn(
        "type_recommandation",
        F.when(
            F.col("sous_categorie") == "Nettoyants et démaquillants",
            "gel_nettoyant"
        ).when(
            F.col("sous_categorie") == "Crèmes hydratantes",
            "creme_hydratante"
        ).when(
            (F.col("categorie") == "Protection solaire") &
            (F.col("sous_categorie") == "Visage"),
            "ecran_solaire"
        ).when(
            F.col("sous_categorie") == "Sérums",
            "serum"
        ).when(
            F.col("sous_categorie") == "Anti-imperfections",
            "anti_imperfections"
        ).when(
            F.col("sous_categorie") == "Soins anti-taches",
            "anti_taches"
        ).when(
            F.col("sous_categorie") == "Soins des lèvres",
            "soins_levres"
        ).when(
            F.col("sous_categorie") == "Soins anti-âge",
            "anti_age"
        )
    )

    # 6. Identification des recommandations principales
    catalogue = catalogue.withColumn(
        "niveau_recommandation",
        F.when(
            F.col("type_recommandation").isin(
                "gel_nettoyant",
                "creme_hydratante",
                "ecran_solaire"
            ),
            "principal"
        ).otherwise("complementaire")
    )

    # 7. Sélection des informations utiles
    colonnes = [
        "categorie",
        "sous_categorie",
        "type_recommandation",
        "niveau_recommandation",
        "marque",
        "produit",
        "contenance",
        "gtin14",
        "prix_min",
        "prix_median",
        "prix_max",
        "openbeauty_product_name",
        "obf_match",
        "enseigne_moins_chere",
        "ingredients_text"
    ]

    return catalogue.select(*colonnes)


if __name__ == "__main__":
    # 1. Initialisation de Spark
    spark = SparkSession.builder \
        .appName("PreparationCatalogueFinal") \
        .getOrCreate()

    # 2. Lecture du catalogue enrichi
    df = spark.read.parquet(
        "/app/data/work/joined/catalogue_enriched"
    )

    catalogue_final = select_catalog(df)
    catalogue_final.groupBy("type_recommandation").count().show()
    catalogue_final.write.mode("overwrite").parquet("/app/data/work/catalogue_final")
    spark.stop()
