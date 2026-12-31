"""Contrôle indépendant des résultats Spark, à partir des fichiers locaux."""
import argparse
from bisect import bisect_right
from datetime import date
from decimal import Decimal
import json
from pathlib import Path

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / "data/work"


def check(condition, message):
    if not condition:
        raise ValueError(message)


def verify(day):
    pointer = WORK / "choosme" / f"{day}.json"
    stats = json.loads(pointer.read_text(encoding="utf8"))
    folder = pointer.parent / stats["run"]
    catalogue = pd.read_parquet(folder / "catalogue_final_corrige")
    check(len(catalogue) == stats["retenus"] and catalogue.gtin14.is_unique
          and catalogue.id.is_unique, "Les produits ne sont pas uniques.")
    check(stats["retenus"] + stats["exclus"] == stats["chooseme"], "Volumes incohérents.")
    decisions = pd.read_parquet(folder / "controle")
    check(decisions.decision.value_counts().to_dict() == stats["controle"], "Bilan des exclusions incohérent.")
    check(set(decisions.loc[decisions.decision == "retenu", "id"]) == set(catalogue.id),
          "Des produits acceptés manquent au catalogue.")

    source = ROOT / "data/raw/choosme" / day / "catalogue.jsonl"
    with source.open(encoding="utf8") as stream:
        items = [json.loads(line, parse_float=Decimal) for line in stream]
    by_id = {item["id"]: item for item in items}
    check(len(by_id) == len(items) == stats["chooseme"], "Nombre de lignes brutes incohérent.")
    check(sum(item["detail"] is not None for item in items) == stats["fiches"], "Fiches absentes.")
    for product in catalogue.itertuples():
        raw = by_id[product.id]
        detail = raw["detail"]
        code = product.gtin14
        check(detail and code == detail["gtin"] and len(code) == 14
              and sum(int(d) * w for d, w in zip(code, [3, 1] * 7)) % 10 == 0, f"Code invalide {code}")
        sellers = [(x["price"], x["seller"]) for x in detail["offers"] if x["stock"] == "in_stock"
                   and x["status"] == "VALID" and x["anomaly"] is False and x["price"] and x["price"] > 0]
        check(len({seller for _, seller in sellers}) >= 2 and not detail["suspended"]
              and min(sellers) == (product.prix_min, product.enseigne_moins_chere)
              and raw["price"] == detail["price"] == product.prix_min
              and raw["url"] == detail["url"] == product.url, f"Offres incohérentes {code}")

    facts = pd.read_parquet(WORK / "openbeauty/products.parquet", columns=["gtin14"])
    matched = catalogue.gtin14.isin(facts.gtin14)
    check((catalogue.obf_match == matched).all() and matched.sum() == stats["correspondances"],
          "Jointure Open Beauty Facts incohérente.")
    previous = pd.read_parquet(WORK / "catalogue_final_corrige")
    previous = previous[previous.niveau_recommandation == "principal"].set_index("gtin14")
    old = catalogue.gtin14.map(previous.prix_min)
    check(old.notna().sum() == stats["comparables"]
          and (old.fillna(0) == catalogue.prix_novembre.fillna(0)).all(), "Prix de novembre incohérents.")

    def amounts(step):
        series = catalogue.loc[catalogue.type_recommandation == step, "prix_min"]
        return [int(price * 100) for price in series]

    # Le contrôle utilise les prix unitaires des produits, sans les fréquences de Spark SQL.
    cleansers, creams, suns = map(amounts, ("gel_nettoyant", "creme_hydratante", "ecran_solaire"))
    pairs = sorted(a + b for a in cleansers for b in creams)
    distribution = pd.read_parquet(folder / "distribution")
    cents = (distribution.prix_total * 100).astype("int64")
    check(len(pairs) * len(suns) == stats["routines"] == distribution.nombre.sum(), "Total incorrect.")
    check(min(pairs) + min(suns) == cents.min() and max(pairs) + max(suns) == cents.max(),
          "Bornes incorrectes.")
    check(len(cents) == stats["prix_distincts"] and cents.is_unique, "Montants répétés.")
    for limit, count in stats["budgets"].items():
        budget = int(limit) * 100
        manual = sum(bisect_right(pairs, budget - price) for price in suns)
        check(manual == count == distribution.loc[cents <= budget, "nombre"].sum(),
              f"Nombre de paniers incorrect à {limit} €")
        print(f"{limit} € · {manual} paniers")
    print(f"{day} · {len(catalogue)} produits, {matched.sum()} correspondances, contrôles réussis.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("date", type=date.fromisoformat)
    verify(parser.parse_args().date.isoformat())
