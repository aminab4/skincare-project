import json
from html import escape
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st


ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / "data" / "work"
STEPS = {"nettoyant": "Nettoyant", "hydratant": "Hydratant", "solaire": "Protection solaire"}
st.set_page_config(page_title="Amizah Skincare · Ma routine visage", layout="wide")
st.html(Path(__file__).with_name("style.css"))


def euros(cents):
    return f"{int(cents) // 100},{int(cents) % 100:02d} €"


def number(n):
    return f"{int(n):,}".replace(",", " ")


def cents(series):
    return (series * 100).astype("int64")


@st.cache_data(show_spinner=False)
def load_data(revision):
    stats = json.loads((WORK / "bilan.json").read_text(encoding="utf8"))
    prices = pd.read_parquet(WORK / "distribution")
    prices["centimes"] = cents(prices.prix_total)
    prices = prices.sort_values("centimes")
    prices["cumul"] = prices.nombre.cumsum()
    columns = ["routine_id", "prix_total"] + [step + "_gtin" for step in STEPS]
    baskets = pd.read_parquet(WORK / "routines", columns=columns)
    baskets["total"] = cents(baskets.prix_total)
    baskets = baskets.sort_values(["total", "routine_id"]).reset_index(drop=True)
    products = pd.read_parquet(WORK / "catalogue_final_corrige").set_index("gtin14")
    products["centimes"] = cents(products.prix_min)
    if len(baskets) != stats["routines"] or prices.nombre.sum() != len(baskets):
        raise ValueError("Exports incomplets")
    return stats, prices, baskets, products


@st.cache_data(show_spinner=False)
def load_update(folder):
    stats = json.loads((folder / "bilan.json").read_text(encoding="utf8"))
    products = pd.read_parquet(folder / "catalogue_final_corrige").set_index("id")
    products["centimes"] = cents(products.prix_min)
    prices = pd.read_parquet(folder / "distribution")
    prices["centimes"] = cents(prices.prix_total)
    prices = prices.sort_values("centimes", ignore_index=True)
    prices["cumul"] = prices.nombre.cumsum()
    if len(products) != stats["retenus"] or prices.cumul.iloc[-1] != stats["routines"]:
        raise ValueError("Relevé incomplet")
    return stats, prices, products


def basket_at(products, prices, rank):
    # Reconstruct a single triplet at the requested price, including ties.
    row = prices.iloc[prices.cumul.searchsorted(rank + 1)]
    total = int(row.centimes)
    offset = rank - int(row.cumul - row.nombre)
    groups = [
        products.loc[products.type_recommandation.eq(kind)].sort_values(["centimes", "id"])
        for kind in ("gel_nettoyant", "creme_hydratante", "ecran_solaire")
    ]
    cleanser, cream, sun = groups
    # For each cleanser, count every cream/sunscreen pair at its residual price.
    suns = sun.centimes.to_numpy()
    creams = cream.centimes.to_numpy()
    for cleaner_id, amount in cleanser.centimes.items():
        remaining = total - amount - creams
        left = suns.searchsorted(remaining, side="left")
        right = suns.searchsorted(remaining, side="right")
        cumulative = (right - left).cumsum()
        if offset >= cumulative[-1]:
            offset -= int(cumulative[-1])
            continue
        i = cumulative.searchsorted(offset, side="right")
        j = left[i] + offset - (cumulative[i - 1] if i else 0)
        return pd.Series({"nettoyant": cleaner_id, "hydratant": cream.index[i],
                          "solaire": sun.index[j], "total": total})
    raise ValueError("Aucun panier ne correspond au rang demandé.")


def show_routine(basket, products, budget):
    rows = []
    for step, label in STEPS.items():
        product = products.loc[basket[step]]
        brand = str(product.marque).strip() if pd.notna(product.marque) else ""
        name = " ".join(product.produit.split())
        if brand and name.casefold().startswith(brand.casefold() + " "):
            name = name[len(brand):].lstrip("- ")
        retailer = product.enseigne_moins_chere
        shop = escape(str(retailer)) if pd.notna(retailer) else ""
        url = product.get("url")
        if isinstance(url, str) and url.startswith("https://choosme.com/produit/"):
            shop += f'<a class="source-link" href="{escape(url)}" target="_blank" rel="noopener noreferrer">Fiche et photo</a>'
        if pd.notna(product.contenance) and product.contenance.replace(" ", "").lower() not in name.replace(" ", "").lower():
            name += " · " + product.contenance
        rows.append(f"""
            <li class="product">
                <span class="step">{label}</span>
                <div class="reference"><strong>{escape(brand)}</strong>{escape(name)}</div>
                <span class="retailer">{shop}</span>
                <span class="price">{euros(product.centimes)}</span>
            </li>""")
    st.html(f"""
        <ul class="products">{"".join(rows)}</ul>
        <div class="total">
            <span>Budget restant <b>{euros(budget - basket.total)}</b></span>
            <span>Total hors livraison <strong>{euros(basket.total)}</strong></span>
        </div>
    """)
    if "nb_releves" in products:
        with st.expander("Historique des prix par boutique"):
            st.caption("Chaque intervalle porte sur la boutique affichée dans le panier. ChoosMe ne relève pas nécessairement les prix tous les jours.")
            for step, label in STEPS.items():
                row = products.loc[basket[step]]
                st.markdown(f"**{label}**")
                st.text(f"{row.enseigne_moins_chere} · {int(row.nb_offres)} boutiques en stock au total")
                if pd.isna(row.nb_releves) or row.nb_releves < 2:
                    st.caption("Trop peu de relevés pour comparer les prix de cette boutique.")
                    continue
                st.caption(f"Du {row.debut_historique:%d/%m/%Y} au {row.fin_historique:%d/%m/%Y} · "
                           f"{int(row.nb_releves)} relevés · Minimum {euros(row.prix_bas * 100)} · "
                           f"Maximum {euros(row.prix_haut * 100)}")
    with st.expander("Ingrédients et codes-barres"):
        for step, label in STEPS.items():
            row = products.loc[basket[step]]
            code = row.get("gtin14", basket[step])
            st.markdown(f"**{label}**")
            if pd.notna(row.get("prix_novembre")):
                old = int(row.prix_novembre * 100)
                delta = int(row.centimes) - old
                change = "Prix inchangé" if not delta else ("Hausse de " if delta > 0 else "Baisse de ") + euros(abs(delta))
                st.caption(f"30 novembre 2026 · {euros(old)} · {change}")
            if pd.isna(code):
                st.caption("Code-barres non collecté pour cette fiche.")
                continue
            st.caption(f"GTIN {code}")
            if pd.notna(row.ingredients_text) and row.ingredients_text:
                st.text(row.ingredients_text)
            elif row.obf_match:
                st.caption("Fiche Open Beauty Facts trouvée, composition non renseignée.")
            else:
                st.caption("Aucune fiche Open Beauty Facts associée à ce code-barres.")


def chart(prices, budget, count):
    data = prices[["centimes", "cumul"]].copy()
    data["budget"] = data.centimes / 100
    start = min(budget // 100, int(data.budget.min()) - 1)
    end = max(int(data.budget.max()) + 1, budget / 100)
    if len(data) > 1500:
        # Keep exact counts at the chosen budget and display one point per horizontal interval.
        end = max(25, int(data.budget.min()) + 5, (budget + 499) // 500 * 5 + 5)
        visible = data.loc[data.centimes <= end * 100]
        stride = max(1, len(visible) // 700)
        data = visible.iloc[::stride].copy().reset_index(drop=True)
        data.loc[len(data)] = [budget, count, budget / 100]
        data.loc[len(data)] = [end * 100, int(visible.cumul.max()), end]
        data = data.drop_duplicates("centimes").reset_index(drop=True)
    data.loc[len(data)] = [start * 100, 0, start]
    if data.budget.max() < end:
        data.loc[len(data)] = [round(end * 100), int(data.cumul.max()), end]
    data = data.sort_values("centimes")
    x = alt.X("budget:Q", title="Budget maximum (€)", scale=alt.Scale(domain=[start, end], zero=False),
              axis=alt.Axis(tickCount=7, grid=False))
    tick_format = "~s" if data.cumul.max() >= 100_000 else "d"
    y = alt.Y("cumul:Q", title="Routines accessibles", stack=None, axis=alt.Axis(tickCount=5, format=tick_format))
    line = alt.Chart(data).mark_area(
        interpolate="step-after", line={"color": "#973e59", "strokeWidth": 2},
        color="#f6e4e8",
    ).encode(x=x, y=y, tooltip=[alt.Tooltip("budget:Q", title="Budget (€)", format=".2f"),
                                 alt.Tooltip("cumul:Q", title="Routines")])
    selected = alt.Chart(pd.DataFrame({"budget": [budget / 100], "cumul": [count]}))
    rule = selected.mark_rule(color="#9f8f91", strokeDash=[4, 4]).encode(x=x)
    dot = selected.mark_circle(size=110, color="#973e59", opacity=1).encode(x=x, y=y)
    graph = (
        (line + rule + dot).properties(height=280, background="transparent")
        .configure_view(stroke=None)
        .configure_axis(domain=False, tickSize=0, labelPadding=8, titlePadding=12,
                        gridColor="#ede6e4", labelColor="#685957", titleColor="#574c4a",
                        titleFontWeight=400, labelFontSize=12, titleFontSize=13)
    )
    st.altair_chart(graph, width="stretch", theme=None)


st.html("""
    <header class="masthead" id="routine">
        <div class="wordmark">Amizah <span>Skincare</span></div>
        <nav aria-label="Sections">
            <a href="#panier" target="_self">Mon panier</a>
            <a href="#budgets" target="_self">Comparer les budgets</a>
        </nav>
    </header>
""")
snapshots = sorted((WORK / "choosme").glob("????-??-??.json"), reverse=True)
choices = [path.stem for path in snapshots] + ["2026-11-30"]
selected_day = choices[0]
if snapshots:
    selected_day = st.selectbox(
        "Relevé de prix", choices,
        format_func=lambda day: f"{day[8:]}/{day[5:7]}/{day[:4]}  ·  " + (
            "Sélection de novembre" if day == "2026-11-30" else "Catalogue ChoosMe"
        ),
        width=320,
    )
updated = selected_day != "2026-11-30"
try:
    if updated:
        pointer = WORK / "choosme" / f"{selected_day}.json"
        folder = pointer.parent / json.loads(pointer.read_text(encoding="utf8"))["run"]
        stats, prices, products = load_update(folder)
    else:
        stats, prices, baskets, products = load_data((WORK / "bilan.json").stat().st_mtime_ns)
except (OSError, ValueError, KeyError):
    st.info("Les résultats Spark de ce relevé sont indisponibles.")
    st.code("docker compose run --rm spark " + ("--update " + selected_day if updated else "--full"),
            language="powershell")
    st.stop()

count_all = stats["routines"]
minimum = int(prices.centimes.min())
maximum = int(prices.centimes.max())
with st.container(key="studio"):
    controls, photos = st.columns([5, 6], gap=None, vertical_alignment="center")
    with controls, st.container(key="controls"):
        st.html('<h1 class="headline">Ma routine visage</h1>')
        if updated:
            amount = st.number_input("Budget maximum (€)", 0.0, float(max(30, maximum // 100 + 1)),
                                     20.0, step=1.0, format="%.2f")
        else:
            budget_label = st.empty()
            amount = st.slider("Budget maximum", 0.0, float(max(30, maximum // 100 + 1)),
                               20.0, step=0.01, format="%.2f €", label_visibility="collapsed")
            budget_label.html(f'<div class="budget-label">Budget maximum <b>{euros(round(amount * 100))}</b></div>')
        budget = round(amount * 100)
        count = int(prices.loc[prices.centimes <= budget, "nombre"].sum())
        st.html(f"""
            <div class="figures" aria-live="polite">
                <div><strong>{number(count)}</strong>Routine{"s" if count != 1 else ""} accessible{"s" if count != 1 else ""}</div>
                <div><strong>{euros(minimum)}</strong>Prix minimum</div>
            </div>
        """)
    with photos:
        assets = ROOT / "app" / "photos"
        st.image([str(assets / name) for name in ("quartz.png", "trousse.png", "vanite.png")],
                 width="stretch", output_format="PNG")

with st.container(key="basket"):
    if count:
        options = {"Prix mini": 0}
        if count >= 3:
            options["Prix médian"] = (count - 1) // 2
        if count >= 2:
            options["Proche du budget"] = count - 1
        heading, selector = st.columns([1, 1.3], vertical_alignment="center")
        heading.html('<h2 class="title" id="panier">Mon panier</h2>')
        selected = selector.segmented_control("Choisir un panier", list(options), default="Prix mini",
                                              required=True, label_visibility="collapsed", width="stretch")
        rank = options[selected]
        if updated:
            basket = basket_at(products, prices, rank)
        else:
            basket = baskets.iloc[rank].rename({step + "_gtin": step for step in STEPS})
        show_routine(basket, products, budget)
    else:
        st.html('<h2 class="title" id="panier">Mon panier</h2>')
        st.info(f"Il manque {euros(minimum - budget)} pour réunir les trois soins à {euros(minimum)}.")

st.html('<h2 class="title" id="budgets">Comparer les budgets</h2>')
st.write(f"À {euros(budget)}, {number(count)} routine{'s' if count != 1 else ''} sur {number(count_all)} {'entrent' if count != 1 else 'entre'} dans votre budget.")
chart(prices, budget, count)
thresholds = "".join(
    f"<div><span>{euros(int(limit) * 100)}</span><b>{number(value)} routines</b></div>"
    for limit, value in stats["budgets"].items()
)
st.html(f'<div class="thresholds">{thresholds}</div>')
with st.expander("Données et méthode de calcul"):
    if updated:
        st.write(f"Sur {number(stats['chooseme'])} références recensées, {number(stats['fiches'])} fiches "
                 f"ont été consultées en détail. Spark a retenu {number(stats['candidats']['nettoyant'])} nettoyants, "
                 f"{number(stats['candidats']['hydratant'])} hydratants et {number(stats['candidats']['solaire'])} solaires.")
        st.write(f"Parmi les {number(stats['retenus'])} produits retenus, {number(stats['gtin'])} ont un code-barres. "
                 f"Open Beauty Facts en répertorie {number(stats['correspondances'])} et fournit une liste "
                 f"d’ingrédients pour {number(stats['textes_joints'])} d’entre eux.")
        if "baisses" in stats:
            stable = stats["comparables"] - stats["prix_modifies"]
            st.write(f"Les deux sélections ont {number(stats['comparables'])} codes-barres en commun. "
                     f"Depuis le 30 novembre, on compte {number(stats['baisses'])} baisses de prix, "
                     f"{number(stats['hausses'])} hausses et {number(stable)} prix inchangés.")
            st.write(f"Spark SQL regroupe les {number(count_all)} combinaisons par prix. "
                     f"Le tableau de bord lit {number(stats['prix_distincts'])} montants distincts "
                     "et reconstitue seulement le panier choisi.")
        st.write("Les liens ouvrent la fiche actuelle du comparateur. Les offres peuvent avoir changé depuis le relevé.")
    else:
        st.write("Spark combine les 30 premiers produits de chaque catégorie classés par prix puis par code-barres.")
        st.write(f"Sur {number(stats['retenus'])} références retenues, {number(stats['correspondances'])} "
                 "ont un code-barres présent dans Open Beauty Facts.")
    st.write(f"Le panier le plus cher coûte {euros(maximum)}. Les prix minimums peuvent provenir de "
             "boutiques différentes. Les frais de port sont exclus.")

source = (f"Relevé du {selected_day[8:]}/{selected_day[5:7]}/{selected_day[:4]} · [ChoosMe](https://choosme.com/)"
          if updated else "Prix du 30 novembre 2026 · [ChooseMe](https://choosme.com/barometre-des-prix/noel-2026) (CC BY 4.0)")
st.caption(source + " · Ingrédients issus d’[Open Beauty Facts](https://world.openbeautyfacts.org/)")
