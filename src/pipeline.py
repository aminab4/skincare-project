import argparse
from contextlib import redirect_stdout
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from prepare import prepare_catalog, read_catalog
from prepare_openbeauty import prepare_beauty
from join_datasets import join_catalog
from prepare_catalogue_final import select_catalog
from corriger_catalogue_routines import filter_products
from generer_routines import STEPS, generate_routines


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"


def query(spark, name):
    return spark.sql((ROOT / "sql" / name).read_text(encoding="utf8"))


def run(spark, full):
    start = perf_counter()
    work = DATA / "work"
    output = work if full else work / "sample"
    prices = work / "full" if full else output
    csv = DATA / ("raw/chooseme_2026-11-30.csv" if full else "samples/chooseme.csv")
    jsonl = DATA / ("raw/openbeautyfacts_2026-12-28.jsonl.gz" if full else "samples/openbeauty.jsonl")
    for source in (csv, jsonl):
        if not source.is_file():
            raise FileNotFoundError(source)

    output.mkdir(parents=True, exist_ok=True)
    manifest = output / "bilan.json"
    manifest.unlink(missing_ok=True)
    times = {}
    previous = start

    def checkpoint(stage):
        nonlocal previous
        now = perf_counter()
        times[stage] = round(now - previous, 3)
        print(f"{stage} : {times[stage]} s", flush=True)
        previous = now

    raw = read_catalog(spark, csv)
    stats = {"chooseme": raw.count(), "signalements": raw.where("drapeau_qualite IS NOT NULL").count()}
    prepare_catalog(raw).write.mode("overwrite").parquet(str(prices / "catalog.parquet"))
    catalog = spark.read.parquet(str(prices / "catalog.parquet"))
    catalog.createOrReplaceTempView("catalog")
    summary = query(spark, "catalog_summary.sql")
    summary.coalesce(1).write.mode("overwrite").option("header", True).csv(str(prices / "catalog_summary"))
    stats["retenus"] = catalog.count()
    if not stats["retenus"]:
        raise ValueError("Catalogue vide")
    stats["exclus"] = stats["chooseme"] - stats["retenus"]
    checkpoint("prix")

    beauty = output / "openbeauty"
    stats.update(prepare_beauty(spark, jsonl, beauty))
    checkpoint("openbeauty")
    joined = output / "joined"
    enriched = join_catalog(spark, catalog, beauty, joined)
    counts = enriched.agg(
        F.count("*"), F.countDistinct("gtin14"), F.count_if("obf_match"), F.count("ingredients_text")
    ).first()
    if counts[0] != stats["retenus"] or counts[1] != stats["retenus"]:
        raise ValueError("La jointure doit conserver une ligne par GTIN.")
    stats.update(correspondances=counts[2], taux_pct=round(100 * counts[2] / counts[0], 2),
                 textes_joints=counts[3], ingredients_joints=spark.read.parquet(str(joined / "detail_ingredients")).count())
    checkpoint("jointure")

    initial = output / "catalogue_final"
    corrected = output / "catalogue_final_corrige"
    select_catalog(enriched).write.mode("overwrite").parquet(str(initial))
    selected = spark.read.parquet(str(initial))
    stats["catalogue_initial"] = selected.count()
    filter_products(selected).write.mode("overwrite").parquet(str(corrected))
    products = spark.read.parquet(str(corrected))
    sizes = {row[0]: row[1] for row in products.groupBy("type_recommandation").count().collect()}
    stats["catalogue_corrige"] = sum(sizes.values())
    stats["candidats"] = {step: sizes.get(category, 0) for step, category in STEPS.items()}
    expected = 1
    for size in stats["candidats"].values():
        expected *= min(30, size)
    if not expected:
        raise ValueError("Une étape de la routine est vide.")
    principal = products.where("niveau_recommandation = 'principal'")
    coverage = principal.agg(F.count_if("obf_match"), F.count("ingredients_text")).first()
    stats.update(candidats_avec_obf=coverage[0], candidats_avec_texte=coverage[1])
    checkpoint("catalogue")

    destination = output / "routines"
    generate_routines(products).repartition(4, "routine_id").write.mode("overwrite").parquet(str(destination))
    routines = spark.read.parquet(str(destination))
    metrics = routines.agg(
        F.count("*"), F.countDistinct("routine_id"), F.min("prix_total"), F.max("prix_total"),
        F.avg("prix_total"), F.count_if(F.expr("prix_total != nettoyant_prix + hydratant_prix + solaire_prix"))
    ).first()
    if metrics[0] != expected or metrics[1] != expected or metrics[5]:
        raise ValueError("Combinaisons manquantes, dupliquées ou mal calculées.")
    stats.update(routines=metrics[0], minimum=float(metrics[2]), maximum=float(metrics[3]),
                 moyenne=round(float(metrics[4]), 2), partitions=routines.rdd.getNumPartitions())
    checkpoint("routines")

    routines.createOrReplaceTempView("routines")
    distribution = query(spark, "routine_prices.sql")
    plan = output / "plan.txt"
    with plan.open("w", encoding="utf8") as stream, redirect_stdout(stream):
        distribution.explain(mode="formatted")
    print(plan.read_text(encoding="utf8"))
    distribution.write.mode("overwrite").parquet(str(output / "distribution"))
    spark.read.parquet(str(output / "distribution")).createOrReplaceTempView("distribution")
    budgets = query(spark, "budgets.sql").cache()
    stats["budgets"] = {str(row.budget): row.accessibles for row in budgets.collect()}
    budgets.coalesce(1).write.mode("overwrite").option("header", True).csv(str(output / "budgets"))
    budgets.unpersist()
    if not full:
        totals = sorted(float(row.prix_total) for row in routines.select("prix_total").collect())
        if totals != [33.0, 37.0] or stats["correspondances"] != 3 or stats["retenus"] != 5:
            raise ValueError("Échec du contrôle manuel sur l'échantillon.")
    checkpoint("sql")
    stats.update(secondes=times, total_secondes=round(perf_counter() - start, 3),
                 mode=spark.sparkContext.master, shuffle=spark.conf.get("spark.sql.shuffle.partitions"))
    print(json.dumps(stats, ensure_ascii=False, indent=2))
    temporary = manifest.with_suffix(".tmp")
    temporary.write_text(json.dumps(stats, indent=2), encoding="utf8")
    temporary.replace(manifest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--full", action="store_true")
    mode.add_argument("--update", metavar="YYYY-MM-DD", help="Analyser une collecte ChoosMe")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("Amizah Skincare").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.update:
            from update_catalog import update
            update(spark, args.update)
        else:
            run(spark, args.full)
    finally:
        spark.stop()
