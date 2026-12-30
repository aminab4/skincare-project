from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("VerifierGTIN").getOrCreate()

df = spark.read.parquet(
    "/app/data/work/joined/catalogue_enriched"
)

print("\n===== VERIFICATION DES GTIN =====")

# Nombre total de lignes
print("Nombre total de lignes :", df.count())

# Nombre de GTIN manquants
print(
    "GTIN manquants :",
    df.filter(
        F.col("gtin14").isNull() |
        (F.trim(F.col("gtin14")) == "")
    ).count()
)

# Nombre de GTIN distincts non nuls
print(
    "GTIN distincts non nuls :",
    df.filter(F.col("gtin14").isNotNull())
      .select("gtin14")
      .distinct()
      .count()
)

# Recherche des GTIN présents plusieurs fois
doublons = (
    df.filter(F.col("gtin14").isNotNull())
      .groupBy("gtin14")
      .count()
      .filter(F.col("count") > 1)
      .orderBy(F.desc("count"))
)

print("\n===== GTIN EN DOUBLON =====")
doublons.show(20, truncate=False)

print("Nombre de GTIN en doublon :", doublons.count())

spark.stop()
