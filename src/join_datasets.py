from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def join_catalog(spark, catalog, beauty_dir, output):
    products = spark.read.parquet(str(beauty_dir / "products.parquet"))
    ingredients = spark.read.parquet(str(beauty_dir / "ingredients.parquet"))
    valid = products.filter("gtin14 IS NOT NULL")
    if valid.groupBy("gtin14").count().where("count > 1").take(1):
        raise ValueError("Plusieurs fiches Open Beauty Facts pour un GTIN.")

    prices = catalog.selectExpr(
        "gtin", "gtin AS gtin14", "product_name AS produit", "brand AS marque",
        "category AS categorie", "subcategory AS sous_categorie", "package_size AS contenance",
        "price_min_eur AS prix_min", "price_median_eur AS prix_median",
        "price_max_eur AS prix_max", "lowest_price_retailer AS enseigne_moins_chere",
        "observed_date AS date_releve",
    )
    # Une fiche sans nom reste une correspondance par code-barres.
    facts = valid.select(
        "gtin14", F.lit(True).alias("obf_match"),
        F.coalesce("product_name", "product_name_fr", "product_name_en").alias("openbeauty_product_name"),
        F.coalesce("ingredients_text_fr", "ingredients_text", "ingredients_text_en").alias("ingredients_text"),
        "ingredients_text_fr", "ingredients_text_en", "brands", "categories", "product_type",
    )
    enriched = prices.join(facts, "gtin14", "left").fillna(False, ["obf_match"])
    enriched.write.mode("overwrite").parquet(str(output / "catalogue_enriched"))
    detail = prices.select(
        "gtin14", "produit", "marque", "categorie", "prix_min", "prix_median"
    ).join(ingredients.drop("product_name"), "gtin14")
    detail.write.mode("overwrite").parquet(str(output / "detail_ingredients"))
    return spark.read.parquet(str(output / "catalogue_enriched"))


if __name__ == "__main__":
    spark = SparkSession.builder.appName("Jointure des catalogues").getOrCreate()
    work = Path("/app/data/work")
    catalog = spark.read.parquet(str(work / "full/catalog.parquet"))
    join_catalog(spark, catalog, work / "openbeauty", work / "joined").groupBy("obf_match").count().show()
    spark.stop()
