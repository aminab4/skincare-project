import argparse
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_COLUMNS = (
    "categorie", "sous_categorie", "marque", "produit", "contenance", "gtin",
    "nb_enseignes", "prix_min", "prix_median", "prix_max", "ecart_min_max_eur",
    "ecart_min_max_pct", "economie_vs_median_eur", "economie_vs_median_pct",
    "enseigne_moins_chere", "pays_expedition_moins_chere", "port_moins_chere_eur",
    "prix_min_livre_eur", "drapeau_qualite", "date_releve",
)
RAW_SCHEMA = StructType([StructField(name, StringType()) for name in RAW_COLUMNS])
EUROS = DecimalType(10, 2)


def read_catalog(spark, path):
    return spark.read.options(
        header=True, sep=";", encoding="UTF-8", multiLine=True, escape='"',
        enforceSchema=False, mode="FAILFAST",
    ).schema(RAW_SCHEMA).csv(str(path))


def prepare_catalog(raw):
    def clean_text(name):
        return F.nullif(F.trim(F.col(name)), F.lit(""))

    def euros(name):
        return F.regexp_replace(clean_text(name), ",", ".").try_cast(EUROS)

    parsed = raw.select(
        clean_text("gtin").alias("gtin"),
        clean_text("produit").alias("product_name"),
        clean_text("marque").alias("brand"),
        clean_text("categorie").alias("category"),
        clean_text("sous_categorie").alias("subcategory"),
        clean_text("contenance").alias("package_size"),
        clean_text("nb_enseignes").try_cast("int").alias("retailer_count"),
        euros("prix_min").alias("price_min_eur"),
        euros("prix_median").alias("price_median_eur"),
        euros("prix_max").alias("price_max_eur"),
        clean_text("enseigne_moins_chere").alias("lowest_price_retailer"),
        euros("port_moins_chere_eur").alias("shipping_eur"),
        euros("prix_min_livre_eur").alias("delivered_price_eur"),
        clean_text("drapeau_qualite").alias("quality_flag"),
        clean_text("date_releve").try_cast("date").alias("observed_date"),
    )

    accepted = parsed.where(
        F.col("quality_flag").isNull()
        & F.col("gtin").rlike(r"^[0-9]{14}$")
        & F.col("product_name").isNotNull()
        & F.col("category").isNotNull()
        & F.col("observed_date").isNotNull()
        & (F.col("retailer_count") >= 2)
        & (F.col("price_min_eur") > 0)
        & (F.col("price_min_eur") <= F.col("price_median_eur"))
        & (F.col("price_median_eur") <= F.col("price_max_eur"))
    ).drop("quality_flag")

    candidates = accepted.dropDuplicates().withColumn(
        "observations_per_gtin", F.count("*").over(Window.partitionBy("gtin")),
    )
    # Conflicting rows for a barcode need review before any of their prices are used.
    unique = candidates.where("observations_per_gtin = 1").drop("observations_per_gtin")

    face = F.col("category") == "Soins du visage"
    subcategory = F.col("subcategory")
    return (
        unique.withColumn("shipping_eur", F.when(F.col("shipping_eur") >= 0, F.col("shipping_eur")))
        .withColumn(
            "delivered_price_eur",
            F.when(F.col("delivered_price_eur") >= F.col("price_min_eur"), F.col("delivered_price_eur")),
        )
        .withColumn(
            "routine_step",
            F.when(face & (subcategory == "Nettoyants et démaquillants"), "nettoyant")
            .when(face & (subcategory == "Crèmes hydratantes"), "hydratant")
            .when((F.col("category") == "Protection solaire") & (subcategory == "Visage"), "solaire"),
        )
    )


def main():
    parser = argparse.ArgumentParser(description="Prépare le catalogue de prix avec Spark.")
    parser.add_argument("--input", type=Path, required=True, help="Fichier CSV source")
    parser.add_argument("--output", type=Path, required=True, help="Dossier de sorties")
    args = parser.parse_args()

    source = args.input.resolve()
    output = args.output.resolve()
    catalog_path = output / "catalog.parquet"
    summary_path = output / "catalog_summary"
    if not source.is_file():
        parser.error(f"Fichier source introuvable : {source}")
    if any(path == source or path in source.parents for path in (catalog_path, summary_path)):
        parser.error("Le fichier source doit se trouver en dehors des dossiers de sortie.")

    spark = SparkSession.builder.appName("Projet skincare - catalogue de prix").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = read_catalog(spark, source)
        input_count = raw.count()
        catalog = prepare_catalog(raw).cache()
        clean_count = catalog.count()
        if clean_count == 0:
            raise ValueError("Le catalogue nettoyé est vide. Vérifiez le CSV source.")

        catalog.write.mode("overwrite").parquet(str(catalog_path))
        catalog.unpersist()
        parquet_catalog = spark.read.parquet(str(catalog_path))
        parquet_catalog.createOrReplaceTempView("catalog")
        sql = (PROJECT_ROOT / "sql" / "catalog_summary.sql").read_text(encoding="utf-8")
        summary = spark.sql(sql)
        print(f"Lignes lues : {input_count} | retenues : {clean_count} | écartées : {input_count - clean_count}")
        print(f"Partitions lues depuis le Parquet : {parquet_catalog.rdd.getNumPartitions()}")
        summary.explain(mode="formatted")
        summary.show(truncate=False)

        summary.coalesce(1).write.mode("overwrite").option("header", True).csv(str(summary_path))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
