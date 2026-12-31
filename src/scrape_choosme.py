"""Collect public category pages and a dated sample of detailed offers."""
import argparse
import json
import math
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from itertools import zip_longest
from pathlib import Path
import re
from threading import Lock
import time
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import requests

from skincare_rules import CATEGORIES, EXCLUDE, INCLUDE, WRONG_USE


SITE = "https://choosme.com"
AGENT = "AmizahSkincare/1.0 (educational catalog study)"
RAW = Path(__file__).resolve().parents[1] / "data/raw/choosme"
NUXT = re.compile(r'<script[^>]*\bid="__NUXT_DATA__"[^>]*>(.*?)</script>', re.S)


def write_json(path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False), encoding="utf8")
    temp.replace(path)


def page_data(html, field):
    # Nuxt stores references to array positions in the public HTML.
    match = NUXT.search(html)
    if not match:
        raise ValueError("Données de la page absentes")
    table = json.loads(match[1])

    def expand(index):
        if index < 0:
            return None
        value = table[index]
        if isinstance(value, list):
            return [expand(i) for i in value]
        if isinstance(value, dict):
            return {key: expand(i) for key, i in value.items()}
        return value

    for position, row in enumerate(table):
        if isinstance(row, dict) and field in row:
            return expand(position)
    raise ValueError(f"Champ absent : {field}")


def read_listing(html, category, page):
    data = page_data(html, "pageSize")
    if data["category"]["slug"] != category or data["page"] != page or not data["all"]:
        raise ValueError("Page de catégorie inattendue")
    products = []
    for item in data["products"]:
        path = f"/produit/{item['slug']}-p{item['id']}"
        if not re.fullmatch(r"/produit/[a-zA-Z0-9-]+-p\d+", path) or path not in html:
            raise ValueError(f"Lien non confirmé : {path}")
        products.append({
            "id": item["id"], "category": item["category"]["slug"], "name": item["nameDisplay"],
            "brand": (item.get("brand") or {}).get("name"), "volume": item.get("volume"),
            "price": item.get("minPrice"), "offers": item.get("offerCount"), "url": SITE + path,
            "image": item.get("imageUrl")
        })
    return {"total": data["total"], "page_size": data["pageSize"], "products": products}


class Collector:
    def __init__(self):
        self.today = datetime.now(timezone.utc).date().isoformat()
        self.folder = RAW / self.today
        self.folder.mkdir(parents=True, exist_ok=True)
        self.rules = RobotFileParser()
        response = requests.get(SITE + "/robots.txt", headers={"User-Agent": AGENT}, timeout=20)
        response.raise_for_status()
        self.rules.parse(response.text.splitlines())
        self.lock = Lock()
        self.next_request = 0
        self.blocked = False
        self.delay = max(1, self.rules.crawl_delay(AGENT) or 0)

    def fetch(self, url, filename, parse):
        path = self.folder / filename
        if path.is_file():
            return json.loads(path.read_text(encoding="utf8"))
        if urlparse(url).netloc != "choosme.com" or not self.rules.can_fetch(AGENT, url):
            raise PermissionError(url)
        with self.lock:
            time.sleep(max(0, self.next_request - time.monotonic()))
            if self.blocked:
                raise RuntimeError("Collecte suspendue par le site")
            if datetime.now(timezone.utc).date().isoformat() != self.today:
                raise RuntimeError("Changement de journée, relancer la collecte")
            self.next_request = time.monotonic() + self.delay

        try:
            response = requests.get(url, headers={"User-Agent": AGENT}, timeout=18, allow_redirects=False)
            if response.status_code in (403, 429):
                self.blocked = True
                raise PermissionError(f"HTTP {response.status_code}, arrêt de la collecte")
            if response.status_code != 200:
                raise ValueError(f"HTTP {response.status_code}")
            result = parse(response.content.decode("utf8"))
            result["retrieved_at"] = datetime.now(timezone.utc).isoformat()
            write_json(path, result)
            return result
        except (requests.RequestException, ValueError, KeyError, TypeError, IndexError) as error:
            with self.lock, (self.folder / "errors.log").open("a", encoding="utf8") as log:
                print(url, str(error)[:220], file=log)
            print(filename, str(error)[:120], flush=True)
            return None

    def listing(self, task):
        category, page = task
        url = f"{SITE}/categorie/{category}?tous=1"
        if page > 1:
            url += f"&page={page}"
        return self.fetch(url, f"page-{category}-{page}.json", lambda html: read_listing(html, category, page))

    def catalog(self, pool):
        first = list(pool.map(self.listing, [(category, 1) for category in CATEGORIES]))
        if not all(first):
            raise RuntimeError("Première page manquante, consulter errors.log")
        tasks = []
        for category, data in zip(CATEGORIES, first):
            pages = math.ceil(data["total"] / data["page_size"])
            tasks.extend((category, page) for page in range(1, pages + 1))
        records = {}
        for (category, page), data in zip(tasks, pool.map(self.listing, tasks)):
            if data:
                for item in data["products"]:
                    if item["category"] == category:
                        records[item["id"]] = dict(item, retrieved_at=data["retrieved_at"])
            if page % 5 == 0:
                print(category, page, len(records), flush=True)
        print(len(records), "fiches distinctes sur", sum(row["total"] for row in first), flush=True)
        if any(not (self.folder / f"page-{category}-{page}.json").is_file() for category, page in tasks):
            raise RuntimeError("Pages manquantes. Relancer la commande pour reprendre.")
        if len(records) != sum(row["total"] for row in first):
            raise RuntimeError("Catalogue incomplet ou modifié pendant la collecte. Vérifier les pages.")
        return list(records.values())


def eligible(category, title):
    label = CATEGORIES[category]
    name = title.lower()
    return (re.search(INCLUDE[label], name) and not re.search(EXCLUDE, name)
            and not re.search(WRONG_USE[label], name))


def freeze(folder, records):
    # Only publish a complete JSONL file. Page files remain available for resuming.
    temp = folder / "catalogue.tmp"
    with temp.open("w", encoding="utf8", newline="\n") as out:
        for item in sorted(records, key=lambda record: record["id"]):
            path = folder / f"detail-{item['id']}.json"
            detail = json.loads(path.read_text(encoding="utf8")) if path.exists() else None
            if detail and detail["url"] != item["url"]:
                raise ValueError("La fiche ne correspond plus au lien de la liste.")
            print(json.dumps(dict(item, detail=detail), ensure_ascii=False), file=out)
    temp.replace(folder / "catalogue.jsonl")


def read_detail(html, item):
    data = page_data(html, "availableMerchantCount")
    product = data["product"]
    if product["id"] != item["id"] or data["currency"] != "EUR":
        raise ValueError("Fiche ou devise différente")
    sellers = []
    for offer in data["offers"]:
        sellers.append({
            "seller": offer["merchant"]["name"], "price": offer.get("price"),
            "stock": offer.get("stockStatus"), "status": offer.get("priceStatus"),
            "anomaly": offer.get("priceIsAnomalous"), "last_seen": offer.get("lastSeenAt"),
            "history": [{"at": entry["recordedAt"], "price": entry["price"]}
                        for entry in offer.get("priceHistory") or []],
        })
    return {
        "id": product["id"], "category": item["category"], "url": item["url"],
        "gtin": product.get("gtin14"), "suspended": data.get("comparisonSuspended"),
        "price": data["currentPrice"], "merchants": data["availableMerchantCount"],
        "offers": sellers, "checked": data.get("lastCheckedAt"),
    }


def shortlist(records, limit):
    # Round-robin lets a resumed run cover the three steps even on a slow connection.
    groups = []
    for category in CATEGORIES:
        candidates = [
            item for item in records
            if item["category"] == category and (item["price"] or 0) > 0 and (item["offers"] or 0) >= 2
            and eligible(category, item["name"])
        ]
        groups.append(sorted(candidates, key=lambda item: (item["price"], item["id"]))[:limit])
    return [item for row in zip_longest(*groups) for item in row if item]


def main():
    parser = argparse.ArgumentParser(description="Relevé des prix visage de ChoosMe")
    limit = parser.add_mutually_exclusive_group()
    limit.add_argument("--details", type=int, default=60, help="Fiches détaillées par catégorie")
    limit.add_argument("--all-details", action="store_true", help="Toutes les fiches candidates")
    args = parser.parse_args()
    if args.details < 0:
        parser.error("Nombre de fiches négatif")
    collector = Collector()

    def detail(item):
        return collector.fetch(item["url"], f"detail-{item['id']}.json",
                               lambda html: read_detail(html, item))

    with ThreadPoolExecutor(max_workers=2) as pool:
        records = collector.catalog(pool)
        selected = shortlist(records, len(records) if args.all_details else args.details)
        complete = 0
        for n, row in enumerate(pool.map(detail, selected), start=1):
            complete += int(row is not None)
            if n % 25 == 0:
                print(f"Fiches reçues : {complete}/{n}", flush=True)
        if args.all_details and complete != len(selected):
            raise RuntimeError("Certaines fiches sont absentes. Relancer la commande pour reprendre.")
        freeze(collector.folder, records)
        print(f"{complete} fiches détaillées sur {len(selected)}")


if __name__ == "__main__":
    main()
