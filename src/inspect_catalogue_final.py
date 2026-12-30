from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("InspectCatalogueFinal").getOrCreate()

df = spark.read.parquet("/app/data/work/catalogue_final")

print("\n===== SCHEMA DU CATALOGUE FINAL =====")
df.printSchema()

print("\n===== EXEMPLES DE PRODUITS =====")
df.select("*").show(5, truncate=False)

spark.stop()
