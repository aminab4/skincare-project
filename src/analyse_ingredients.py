from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("AnalyseIngredients").getOrCreate()

df = spark.read.parquet(
    "/app/data/work/joined/catalogue_enriched"
)

correspondants = df.filter(
    F.col("openbeauty_product_name").isNotNull()
)

print("\n===== QUALITE DES INGREDIENTS =====")

correspondants.select(
    F.count("*").alias("produits_correspondants"),
    F.sum(
        F.when(
            F.col("ingredients_text").isNotNull() &
            (F.trim(F.col("ingredients_text")) != ""),
            1
        ).otherwise(0)
    ).alias("avec_ingredients"),
    F.sum(
        F.when(
            F.col("ingredients_text").isNull() |
            (F.trim(F.col("ingredients_text")) == ""),
            1
        ).otherwise(0)
    ).alias("sans_ingredients")
).show()

print("\n===== REPARTITION PAR CATEGORIE =====")

correspondants.groupBy("categorie").count().orderBy(
    F.desc("count")
).show(20, truncate=False)

spark.stop()
