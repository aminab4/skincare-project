from pyspark.sql import SparkSession, functions as F


STEPS = {
    "nettoyant": "gel_nettoyant",
    "hydratant": "creme_hydratante",
    "solaire": "ecran_solaire",
}


def generate_routines(catalog):
    main = catalog.filter(
        "niveau_recommandation = 'principal' AND prix_min > 0 "
        "AND gtin14 IS NOT NULL AND produit IS NOT NULL"
    )
    selections = []
    for prefix, category in STEPS.items():
        selection = (
            main.where(F.col("type_recommandation") == category)
            .orderBy("prix_min", "gtin14").limit(30)
            .select(
                F.col("gtin14").alias(prefix + "_gtin"),
                F.col("produit").alias(prefix + "_produit"),
                F.col("marque").alias(prefix + "_marque"),
                F.col("prix_min").alias(prefix + "_prix"),
            )
        )
        selections.append(selection)

    cleanser, moisturizer, sunscreen = selections
    # Le crossJoin porte uniquement sur les trois sélections, jamais sur les catalogues bruts.
    combinations = cleanser.crossJoin(F.broadcast(moisturizer)).crossJoin(F.broadcast(sunscreen))
    return (
        combinations.filter(
            (F.col("nettoyant_gtin") != F.col("hydratant_gtin"))
            & (F.col("nettoyant_gtin") != F.col("solaire_gtin"))
            & (F.col("hydratant_gtin") != F.col("solaire_gtin"))
        )
        .withColumn("prix_total", F.expr("nettoyant_prix + hydratant_prix + solaire_prix"))
        .withColumn("routine_id", F.concat_ws("-", "nettoyant_gtin", "hydratant_gtin", "solaire_gtin"))
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("GenerationRoutinesSkincare").getOrCreate()
    catalog = spark.read.parquet("/app/data/work/catalogue_final_corrige")
    generate_routines(catalog).write.mode("overwrite").parquet("/app/data/work/routines")
    spark.stop()
