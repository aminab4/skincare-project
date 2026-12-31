"""Build an independent, dated Spark snapshot from public ChoosMe listings."""
from contextlib import redirect_stdout
from datetime import date
import json
import math
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from pyspark.sql import functions as F, Window

from generer_routines import STEPS
from skincare_rules import CATEGORIES, EXCLUDE, INCLUDE, WRONG_USE


ROOT = Path(__file__).resolve().parents[1]
SCHEMA = """
    id LONG, category STRING, name STRING, brand STRING, volume STRING, price DECIMAL(10,2),
    offers INT, url STRING, image STRING, retrieved_at TIMESTAMP,
    detail STRUCT<id:LONG, url:STRING, retrieved_at:TIMESTAMP, gtin:STRING, price:DECIMAL(10,2), merchants:INT, suspended:BOOLEAN,
        checked:TIMESTAMP, offers:ARRAY<STRUCT<seller:STRING, price:DECIMAL(10,2),
        stock:STRING, status:STRING, anomaly:BOOLEAN, last_seen:TIMESTAMP,
        history:ARRAY<STRUCT<at:TIMESTAMP, price:DECIMAL(10,2)>>>>>
"""


def audit_products(raw, vendors):
    name = F.lower("name")
    step = F.lit(None).cast("string")
    for category, label in CATEGORIES.items():
        matches = (F.col("category") == category) & name.rlike(INCLUDE[label]) & ~name.rlike(WRONG_USE[label])
        step = F.when(matches, label).otherwise(step)
    base = (raw.join(vendors, "id", "left")
            .withColumn("type_recommandation", step)
            .withColumn("gtin14", F.col("detail.gtin")))
    # La somme pondérée des 14 chiffres, clé incluse, doit être un multiple de 10.
    valid_code = F.expr("""
        gtin14 RLIKE '^[0-9]{14}$' AND gtin14 <> '00000000000000' AND
        aggregate(sequence(1, 14), 0, (s, i) ->
            s + try_cast(substring(gtin14, i, 1) AS INT) * IF(i % 2 = 1, 3, 1)) % 10 = 0
    """)
    consistent = F.expr("""
        NOT detail.suspended AND detail.merchants >= 2 AND vendors >= 2
        AND price = best.offer_price AND price = detail.price AND highest <= 3 * price
    """)
    small = F.lower("volume").rlike(r"^\s*(?:[0-9]|[12][0-9])\s*(?:ml|g)\b")
    decision = (F.when(~F.coalesce(F.expr("price > 0 AND offers >= 2"), F.lit(False)), "prix_ou_offres")
                .when(F.col("type_recommandation").isNull() | name.rlike(EXCLUDE) | small, "nom_ou_format")
                .when(F.col("detail").isNull(), "fiche_absente")
                .when(~F.coalesce(valid_code, F.lit(False)), "code_invalide")
                .when(~F.coalesce(consistent, F.lit(False)), "offres_incoherentes")
                .otherwise("retenu"))
    # Les fiches déjà exclues ne peuvent pas remplacer une offre valide du même code.
    by_key = Window.partitionBy("decision", "gtin14").orderBy("price", "id")
    return (base.withColumn("decision", decision)
            .withColumn("rang", F.row_number().over(by_key))
            .withColumn("decision", F.when(F.expr("decision = 'retenu' AND rang > 1"), "doublon_gtin")
                        .otherwise(F.col("decision"))))


def prepare_snapshot(raw, previous, beauty, out):
    detailed = raw.where("detail IS NOT NULL")
    offers = (detailed.select("id", F.explode("detail.offers").alias("offer"))
              .select("id", "offer.*").where("length(trim(seller)) > 0"))
    history = (offers.select("id", "seller", F.explode("history").alias("event"))
               .select("id", "seller", "event.*").filter("price > 0 AND at IS NOT NULL")
               .dropDuplicates())
    history.write.parquet(str(out / "historique"))
    # Le minimum historique doit concerner la même boutique que le prix du panier.
    events = raw.sparkSession.read.parquet(str(out / "historique"))
    history_by_seller = (events.groupBy("id", "seller")
                         .agg(F.min("at").alias("debut_historique"), F.max("at").alias("fin_historique"),
                              F.countDistinct("at").alias("nb_releves"), F.min("price").alias("prix_bas"),
                              F.max("price").alias("prix_haut"))
                         .withColumnRenamed("seller", "enseigne_moins_chere"))
    current = (offers.where("status = 'VALID' AND stock = 'in_stock' AND NOT anomaly AND price > 0")
               .groupBy("id", "seller").agg(F.min("price").alias("offer_price")).cache())
    current.write.parquet(str(out / "offres"))
    vendors = current.groupBy("id").agg(
        F.count("*").alias("vendors"),
        F.min(F.struct("offer_price", "seller")).alias("best"),
        F.max("offer_price").alias("highest"),
    )
    audit = (audit_products(raw, vendors)
             .withColumn("date_verification", F.col("detail.checked")).drop("detail").cache())
    audit.select("id", "gtin14", "decision").write.parquet(str(out / "controle"))
    reasons = {r.decision: r["count"] for r in audit.groupBy("decision").count().collect()}
    products = (audit.where("decision = 'retenu'")
                .selectExpr("id", "gtin14", "type_recommandation", "name AS produit",
                            "brand AS marque", "volume AS contenance", "price AS prix_min",
                            "best.seller AS enseigne_moins_chere", "url", "image", "retrieved_at",
                            "vendors AS nb_offres", "date_verification"))
    facts = (beauty.where("gtin14 IS NOT NULL")
             .select("gtin14", F.lit(True).alias("obf_match"),
                     F.coalesce("ingredients_text_fr", "ingredients_text", "ingredients_text_en")
                     .alias("ingredients_text")))
    november = (previous.where(F.col("type_recommandation").isin(list(STEPS.values())))
                .where("niveau_recommandation = 'principal'")
                .selectExpr("gtin14", "prix_min AS prix_novembre"))
    enriched = (products.join(facts, "gtin14", "left").join(november, "gtin14", "left")
                .join(history_by_seller, ["id", "enseigne_moins_chere"], "left")
                .fillna(False, ["obf_match"]))
    enriched.write.parquet(str(out / "catalogue_final_corrige"))
    audit.unpersist()
    current.unpersist()
    return reasons


def update(spark, day):
    start = perf_counter()
    day = date.fromisoformat(day).isoformat()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    work = ROOT / "data/work"
    source = ROOT / "data/raw/choosme" / day / "catalogue.jsonl"
    if not source.is_file():
        raise FileNotFoundError(f"{source} absent. Copier le relevé daté ou lancer le collecteur du jour.")
    if not (work / "bilan.json").exists():
        raise FileNotFoundError("Préparer le relevé initial avec --full avant la mise à jour.")
    previous = spark.read.parquet(str(work / "catalogue_final_corrige"))
    beauty = spark.read.parquet(str(work / "openbeauty/products.parquet"))
    raw = spark.read.schema(SCHEMA).option("mode", "FAILFAST").json(str(source)).cache()
    size, identifiers, details, errors = raw.agg(
        F.count("*"), F.countDistinct("id"), F.count("detail"),
        F.count_if(F.col("retrieved_at").isNull() | (F.to_date("retrieved_at") != F.lit(day).cast("date"))
                   | (F.col("detail").isNotNull() & (
                       ~F.col("id").eqNullSafe(F.col("detail.id")) |
                       ~F.col("url").eqNullSafe(F.col("detail.url")) |
                       ~F.to_date("detail.retrieved_at").eqNullSafe(F.lit(day).cast("date")))))
    ).first()
    if not size or identifiers != size or errors:
        raise ValueError("Collecte vide, identifiants dupliqués, liens ou dates incohérents.")
    folder = work / "choosme"
    run_id = day + "-" + uuid4().hex[:10]
    out = folder / run_id
    out.mkdir(parents=True)
    reasons = prepare_snapshot(raw, previous, beauty, out)
    raw.unpersist()
    products = spark.read.parquet(str(out / "catalogue_final_corrige"))
    counts = products.agg(
        F.count("*").alias("retained"), F.countDistinct("id").alias("ids"),
        F.countDistinct("gtin14").alias("codes"), F.count_if("obf_match").alias("matches"),
        F.count("ingredients_text").alias("texts"), F.count("prix_novembre").alias("common"),
        F.count_if(F.expr("prix_min < prix_novembre")).alias("down"),
        F.count_if(F.expr("prix_min > prix_novembre")).alias("up"),
        F.count_if(F.expr("nb_releves >= 2")).alias("with_history")
    ).first()
    if not (counts.retained == counts.ids == counts.codes == reasons.get("retenu", 0)
            and sum(reasons.values()) == size):
        raise ValueError("Fiches manquantes ou en double après jointure")
    sizes = {row[0]: row[1] for row in products.groupBy("type_recommandation").count().collect()}
    candidates = {step: sizes.get(label, 0) for step, label in STEPS.items()}
    expected = math.prod(candidates.values())
    if not expected:
        raise ValueError("Il manque une catégorie de soins.")
    prepared_at = perf_counter()
    products.createOrReplaceTempView("candidats")
    distribution = spark.sql((ROOT / "sql/updated_prices.sql").read_text(encoding="utf8"))
    with (out / "plan.txt").open("w", encoding="utf8") as stream, redirect_stdout(stream):
        distribution.explain(mode="formatted")
    distribution.write.parquet(str(out / "distribution"))
    prices = spark.read.parquet(str(out / "distribution"))
    prices.createOrReplaceTempView("distribution")
    total, low, high, average, n_prices = prices.agg(
        F.sum("nombre"), F.min("prix_total"), F.max("prix_total"),
        F.expr("SUM(prix_total * nombre) / SUM(nombre)"), F.count("*")
    ).first()
    if total != expected:
        raise ValueError(f"Distribution incomplète : {total} / {expected}")
    budgets = spark.sql((ROOT / "sql/budgets.sql").read_text(encoding="utf8")).cache()
    budgets.coalesce(1).write.option("header", True).csv(str(out / "budgets"))
    totals = {str(row.budget): row.accessibles for row in budgets.collect()}
    budgets.unpersist()
    calculated_at = perf_counter()
    stats = {
        "date": day, "run": run_id, "chooseme": size, "retenus": counts.retained,
        "exclus": size - counts.retained, "controle": reasons, "candidats": candidates,
        "fiches": details, "gtin": counts.codes, "correspondances": counts.matches,
        "taux_pct": round(100 * counts.matches / counts.codes, 2), "textes_joints": counts.texts,
        "comparables": counts.common, "nouveaux_candidats": counts.retained - counts.common,
        "prix_modifies": counts.down + counts.up, "baisses": counts.down, "hausses": counts.up,
        "offres": spark.read.parquet(str(out / "offres")).count(),
        "historique": spark.read.parquet(str(out / "historique")).count(),
        "produits_avec_historique": counts.with_history,
        "routines": total, "prix_distincts": n_prices, "minimum": float(low), "maximum": float(high),
        "moyenne": round(float(average), 2), "budgets": totals,
        "mode": spark.sparkContext.master, "shuffle": spark.conf.get("spark.sql.shuffle.partitions"),
        "secondes": {"preparation": round(prepared_at - start, 3),
                     "calcul_prix_budgets": round(calculated_at - prepared_at, 3)},
        "total_secondes": round(perf_counter() - start, 3),
    }
    # La dernière version reste lisible pendant tout le traitement.
    manifest = out / "bilan.json"
    manifest.write_text(json.dumps(stats, indent=2), encoding="utf8")
    pointer = out / "ready.tmp"
    pointer.write_text(manifest.read_text(encoding="utf8"), encoding="utf8")
    pointer.replace(folder / (day + ".json"))
    print(json.dumps(stats, indent=2))
