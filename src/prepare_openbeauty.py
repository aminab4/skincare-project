
import argparse
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    ArrayType, DoubleType, StringType, StructField, StructType
)


# Schéma explicite des données Open Beauty Facts
INGREDIENT_SCHEMA = ArrayType(
    StructType([
        StructField("id", StringType(), True),
        StructField("text", StringType(), True),
        StructField("percent", DoubleType(), True),
        StructField("vegan", StringType(), True),
        StructField("vegetarian", StringType(), True),
        StructField("from_palm_oil", StringType(), True),
    ]),
    True
)

SCHEMA = StructType([
    StructField("code", StringType(), True),
    StructField("id", StringType(), True),
    StructField("_id", StringType(), True),
    StructField("product_name", StringType(), True),
    StructField("product_name_fr", StringType(), True),
    StructField("product_name_en", StringType(), True),
    StructField("brands", StringType(), True),
    StructField("categories", StringType(), True),
    StructField("ingredients_text", StringType(), True),
    StructField("ingredients_text_fr", StringType(), True),
    StructField("ingredients_text_en", StringType(), True),
    StructField("product_type", StringType(), True),
    StructField("ingredients", INGREDIENT_SCHEMA, True),
])


def main():
    parser = argparse.ArgumentParser(
        description="Audit et préparation Open Beauty Facts avec PySpark"
    )
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    source = args.input.resolve()
    output = args.output.resolve()

    if not source.is_file():
        parser.error(f"Fichier introuvable : {source}")

    spark = (
        SparkSession.builder
        .appName("Projet skincare - Open Beauty Facts")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Lecture du JSONL compressé
        raw = (
            spark.read
            .schema(SCHEMA)
            .option("mode", "PERMISSIVE")
            .json(str(source))
            .cache()
        )

        # 2. Nettoyage des codes et textes
        def clean(column):
            return F.nullif(F.trim(F.col(column)), F.lit(""))

        prepared = raw.select(
            F.coalesce(
                clean("code"),
                clean("id"),
                clean("_id")
            ).alias("barcode"),
            clean("product_name").alias("product_name"),
            clean("product_name_fr").alias("product_name_fr"),
            clean("product_name_en").alias("product_name_en"),
            clean("brands").alias("brands"),
            clean("categories").alias("categories"),
            clean("ingredients_text").alias("ingredients_text"),
            clean("ingredients_text_fr").alias("ingredients_text_fr"),
            clean("ingredients_text_en").alias("ingredients_text_en"),
            clean("product_type").alias("product_type"),
            F.col("ingredients")
        )

        # 3. Normalisation des codes-barres
        # Les codes restent des chaînes de caractères.
        valid_pattern = r"^([0-9]{8}|[0-9]{12}|[0-9]{13}|[0-9]{14})$"

        prepared = prepared.withColumn(
            "gtin14",
            F.when(
                F.col("barcode").rlike(valid_pattern),
                F.lpad(F.col("barcode"), 14, "0")
            )
        ).cache()

        # 4. Indicateurs de qualité
        total = prepared.count()

        ingredient_count = prepared.where(
            F.length(F.trim(F.col("ingredients_text"))) > 0
        ).count()

        missing_barcode = prepared.where(
            F.col("barcode").isNull()
        ).count()

        invalid_barcode = prepared.where(
            F.col("barcode").isNotNull()
            & F.col("gtin14").isNull()
        ).count()

        valid = prepared.where(F.col("gtin14").isNotNull())

        duplicate_groups = (
            valid.groupBy("gtin14")
            .count()
            .where(F.col("count") > 1)
        )

        duplicate_group_count = duplicate_groups.count()

        duplicate_extra_rows = (
            duplicate_groups
            .agg(F.sum(F.col("count") - 1).alias("n"))
            .first()["n"] or 0
        )

        distinct_barcodes = valid.select("gtin14").distinct().count()

        # 5. Export des produits en Parquet
        products_path = output / "products.parquet"

        prepared.write.mode("overwrite").parquet(
            str(products_path)
        )

        # 6. Transformation de la liste des ingrédients en lignes
        ingredients = (
            prepared
            .select(
                "gtin14",
                "product_name",
                F.explode("ingredients").alias("ingredient")
            )
            .select(
                "gtin14",
                "product_name",
                F.col("ingredient.id").alias("ingredient_id"),
                F.col("ingredient.text").alias("ingredient_name"),
                F.col("ingredient.percent").alias("ingredient_percent"),
                F.col("ingredient.vegan").alias("vegan"),
                F.col("ingredient.vegetarian").alias("vegetarian"),
                F.col("ingredient.from_palm_oil").alias("from_palm_oil")
            )
        )

        ingredient_rows = ingredients.count()

        ingredients_path = output / "ingredients.parquet"

        ingredients.write.mode("overwrite").parquet(
            str(ingredients_path)
        )

        # 7. Affichage du bilan
        print("\n========== AUDIT OPEN BEAUTY FACTS ==========")
        print(f"Nombre total de fiches : {total}")
        print(f"Fiches avec ingredients_text : {ingredient_count}")
        print(f"Codes-barres manquants : {missing_barcode}")
        print(f"Codes-barres invalides : {invalid_barcode}")
        print(f"Codes-barres distincts valides : {distinct_barcodes}")
        print(f"Groupes de codes-barres en doublon : {duplicate_group_count}")
        print(f"Lignes supplémentaires en doublon : {duplicate_extra_rows}")
        print(f"Lignes d'ingrédients extraites : {ingredient_rows}")

        print("\nCouverture des ingrédients :")
        print(f"{ingredient_count / total * 100:.2f} %")

        print("\nExports réalisés :")
        print(products_path)
        print(ingredients_path)

        print("\n=============================================")

        prepared.unpersist()
        raw.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
