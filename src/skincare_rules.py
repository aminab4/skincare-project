# Shared by the collection shortlist and the Spark selection.
CATEGORIES = {
    "nettoyants-et-demaquillants": "gel_nettoyant",
    "cremes-hydratantes": "creme_hydratante",
    "visage": "ecran_solaire",
}
EXCLUDE = (
    r"corps|body|enfant|kids|baby|bébé|lingette|yeux|eye |l[èe]vres|\blips?\b|disque|"
    r"sponge|éponge|coton |cotons |patch|unités|pièces|wipes|brosse|pinceau|"
    r"\b(?:[0-9]|[12][0-9])\s*(?:ml|g)\b|coffret|kit |duo |recharge|refill|mini\b|lot de |[0-9]\s*x\s*[0-9]|"
    r"autobronzant|apr[èe]s.soleil|after sun|cheveux|shampoo|shampoing|"
    r"mains|hands|pieds|gommage|masque|mask|highlighter|maquillage compact"
)
INCLUDE = {
    "gel_nettoyant": r"nettoy|micell|cleans|face wash|facial wash|d[ée]maquill|moussant|hydra[ -]?bio h2o",
    "creme_hydratante": r"cr[èeé]me|cream|moisturi|hydrat|soin de jour|day care|mat\+pores|facial lotion",
    "ecran_solaire": r"(?:spf|fps|ip)\s*([1-9][0-9])\b",
}
WRONG_USE = {
    "gel_nettoyant": r"cc.*spf|pinceaux|brush|lenses",
    "creme_hydratante": r"s[ée]rum|toner|tonique|huile|bronz|eau florale|nettoy|d[ée]maquill|nuit|night|spot cream|lait hydratant|gel douche|\b[3-9][0-9]{2}\s*ml",
    "ecran_solaire": r"bronzant|capillaire|baume à lèvres|fond de teint",
}
