
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("InspectJoin").getOrCreate()

products = spark.read.parquet("/app/data/work/openbeauty/products.parquet")
ingredients = spark.read.parquet("/app/data/work/openbeauty/ingredients.parquet")

print("\n===== SCHEMA PRODUCTS =====")
products.printSchema()

print("\n===== EXEMPLES PRODUCTS =====")
products.show(5, truncate=False)

print("\n===== SCHEMA INGREDIENTS =====")
ingredients.printSchema()

print("\n===== EXEMPLES INGREDIENTS =====")
ingredients.show(5, truncate=False)

spark.stop()
