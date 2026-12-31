from pyspark.sql import SparkSession, functions as F


def filter_products(df):
    name = F.lower(F.col("produit"))
    kind = F.col("type_recommandation")
    unsuitable = name.rlike(r"corps|body|enfant|kids|baby|bébé|lingettes|contour des yeux")
    moisturizer = name.rlike(
        r"s[ée]rum|toner|tonique|huile|(^|[^a-z])oil([^a-z]|$)|highlighter|autobronzant|"
        r"apr[èe]s.?.?soleil|eau florale|nettoyant|d[ée]maquillant|nuit|night|spot cream"
    ) & ~name.rlike("oil free ultra moisturizing lotion|oil control moisturizing cream")
    cleanser = name.rlike(r"cc.*spf|yeux|eye make|l[èe]vres")
    sunscreen = name.rlike(r"bronzant|apr[èe]s.?soleil|maquillage compact")
    wrong_step = (
        ((kind == "creme_hydratante") & moisturizer)
        | ((kind == "gel_nettoyant") & cleanser)
        | ((kind == "ecran_solaire") & sunscreen)
    )
    return df.filter((F.col("niveau_recommandation") != "principal") | ~(unsuitable | wrong_step))


if __name__ == "__main__":
    spark = SparkSession.builder.appName("CorrectionCatalogueRoutines").getOrCreate()
    catalog = spark.read.parquet("/app/data/work/catalogue_final")
    corrected = filter_products(catalog)
    corrected.groupBy("type_recommandation").count().show()
    corrected.write.mode("overwrite").parquet("/app/data/work/catalogue_final_corrige")
    spark.stop()
