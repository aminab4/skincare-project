# Amizah Skincare

Quelles combinaisons de nettoyant, d’hydratant et de protection solaire pour le visage peut-on acheter sans dépasser son budget?

Le traitement batch prépare les catalogues et calcule les paniers dans PySpark. Spark SQL regroupe les routines par prix et calcule les seuils de budget. Streamlit lit les résultats locaux et présente trois exemples parmi les paniers accessibles.

Le 31 décembre 2026, le premier panier coûte **11,11 €** hors livraison. À 20 €, **151 171** combinaisons sont accessibles. Le suivi des prix se limite aux 537 codes-barres communs aux sélections de novembre et décembre.

Les [résultats par budget](resultats/2026-12-31/budgets.csv), le [bilan de la collecte et du traitement](resultats/2026-12-31/bilan.json) et le [plan Spark SQL](resultats/2026-12-31/plan.txt) permettent de consulter les résultats sans Docker. Un clone du dépôt suffit pour le test sur échantillon. Pour relancer le traitement complet et afficher les paniers dans Streamlit, ajouter les trois fichiers bruts datés décrits ci-dessous.

## Rejouer le traitement

Ouvrir Docker Desktop en mode conteneurs Linux et lancer PowerShell dans le dossier du projet. Docker fournit Spark 4.1.3, Java 17 et Python. Les deux petits fichiers fictifs du dossier `data/samples` suffisent pour vérifier le pipeline.

```powershell
docker compose build spark
docker compose run --rm spark
```

Sur les huit lignes de prix, le traitement écarte un doublon, un code invalide et une référence signalée. Trois des cinq références retenues ont une fiche Open Beauty Facts. Une fiche correspond même si son nom principal manque. Les deux nettoyants valent 8 € et 12 €, la crème 10 € et le solaire 15 €. Les deux paniers coûtent donc 33 € et 37 €. Le script contrôle ces totaux, le nombre de produits retenus et le nombre de correspondances. Les résultats vont dans `data/work/sample/`.

### Relevé de novembre et base Open Beauty Facts

Les fichiers bruts restent dans `data/raw/`, hors Git. Pour reproduire les résultats de novembre et décembre, utiliser les deux copies datées du binôme. Le script `py src/fetch_chooseme.py` permet aussi de télécharger et de vérifier le CSV ChooseMe.

| Fichier | Volume | Provenance |
| --- | ---: | --- |
| `chooseme_2026-11-30.csv` | 636 103 octets | [Baromètre ChooseMe](https://choosme.com/barometre-des-prix/noel-2026), relevé du 30 novembre 2026 auprès de 14 boutiques livrant en France, CC BY 4.0 |
| `openbeautyfacts_2026-12-28.jsonl.gz` | 113 153 808 octets | [Open Beauty Facts](https://world.openbeautyfacts.org/data), export complet JSONL compressé conservé le 28 décembre 2026 |

Le contenu d’un nouvel export Open Beauty Facts peut varier. Vérifier les empreintes SHA-256 avant de comparer deux exécutions.

```powershell
Get-FileHash -Path data/raw/*.csv,data/raw/*.gz -Algorithm SHA256 | Format-List Path,Hash
docker compose run --rm spark --full
```

- ChooseMe `2f3fe7c505cbed4e3e8df45cb318a13c25920abcbd56f0fc7994e897051c2958`
- Open Beauty Facts `14a429a0a3cfed0db4c8a0c79187807764526d1892a422afde8e6ad92d6e6568`

### Catalogue du 31 décembre 2026

Après `--full`, copier le fichier `catalogue.jsonl` du binôme dans `data/raw/choosme/2026-12-31/`. Ce fichier suffit pour la nouvelle collecte. Les pages intermédiaires et les photos des marchands ne sont pas nécessaires. Le relevé brut et les fichiers de travail restent hors Git.

```powershell
Get-FileHash data/raw/choosme/2026-12-31/catalogue.jsonl -Algorithm SHA256
docker compose run --rm spark --update 2026-12-31
```

Empreinte SHA-256 du JSONL de 4 803 340 octets `49de2c675b6eae8264e89e9ea803a79c39831a55e4f7c4c56bf84e357175a7e6`.

Le fichier réunit les 60 pages publiques de [nettoyants et démaquillants](https://choosme.com/categorie/nettoyants-et-demaquillants?tous=1), de [crèmes hydratantes](https://choosme.com/categorie/cremes-hydratantes?tous=1) et de [protection solaire visage](https://choosme.com/categorie/visage?tous=1). Chaque ligne donne la date UTC, l’identifiant ChoosMe, la catégorie, le nom, la marque, le format, le prix minimum, le nombre d’offres et les liens. La fiche détaillée ajoute le GTIN, les offres par boutique et les relevés de prix datés.

Pour actualiser les prix un autre jour, installer les dépendances du tableau de bord, puis lancer ces commandes. Prévoir environ 45 minutes pour un volume comparable. Pour la démonstration, garder le JSONL daté afin que les résultats restent reproductibles.

```powershell
$jour = (Get-Date).ToUniversalTime().ToString('yyyy-MM-dd')
.\.venv\Scripts\python.exe src/scrape_choosme.py --all-details
if ($LASTEXITCODE -eq 0) { docker compose run --rm spark --update $jour }
```

Le collecteur lit [robots.txt](https://choosme.com/robots.txt), espace les départs des requêtes d’au moins une seconde et s’arrête sur un refus HTTP 403 ou 429. Consulter les [conditions d’utilisation](https://choosme.com/conditions-utilisation) avant une nouvelle collecte. Le relevé se fait sur les pages publiques sans télécharger les photos. Pour tester la collecte, remplacer `--all-details` par `--details 5` sur une nouvelle journée. La limite porte sur les fiches par catégorie, les listes restent complètes. En cas d’interruption, relancer la commande le même jour UTC. Les fichiers déjà enregistrés sont réutilisés. Vérifier `errors.log` en cas de pages manquantes.

### Tableau de bord

Avec Python 3.14 sous Windows, installer les dépendances une fois, puis lancer la dernière commande pour chaque session. Le tableau de bord utilise les sorties du traitement complet.

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py
```

Ouvrir [Streamlit en local](http://localhost:8501). Le dernier relevé disponible est présélectionné. À 20 €, comparer le panier minimum, celui du milieu du classement par prix et celui qui se rapproche le plus du budget. Pour un nombre pair, le panier médian est celui du rang inférieur. Les liens ouvrent les fiches produits actuelles sur ChoosMe. Leurs prix peuvent avoir changé.

Pour contrôler les résultats de décembre, exécuter `.\.venv\Scripts\python.exe src/verify_update.py 2026-12-31`. Ce script compare les produits avec les offres brutes et refait les jointures en Python. Il trie les prix des paires nettoyant + hydratant et compte par recherche binaire les paires accessibles après déduction du solaire. Cela permet de vérifier les trois seuils indépendamment du SQL.

## Résultats du 31 décembre 2026

| Étape | Volume |
| --- | ---: |
| Références distinctes dans les listes | 2 791 |
| Fiches détaillées consultées après présélection | 1 947 |
| Offres en stock et valides, par produit et boutique, avant filtrage final | 7 688 |
| Relevés historiques distincts, avant filtrage final | 32 994 |
| Produits retenus avec un GTIN unique | 1 925 |
| Produits trouvés dans Open Beauty Facts | 362 sur 1 925 (18,81 %) |
| Produits avec une liste d’ingrédients en texte | 103 |

`src/update_catalog.py` attribue un motif à chaque exclusion. Le contrôle des prix et du nombre d’offres écarte 71 références. Les règles de nom, catégorie et format en écartent 776. Les autres exclusions concernent les fiches absentes (0), les codes invalides (0), les offres incohérentes (19) et les doublons de GTIN (0). Les filtres par mots-clés peuvent laisser passer des erreurs de classement.

Le GTIN doit avoir 14 chiffres et une clé de contrôle valide. Chaque produit retenu doit avoir au moins deux vendeurs en stock avec des prix valides. La comparaison doit être active, le minimum identique sur la liste, la fiche et les offres, et le maximum des prix par vendeur inférieur ou égal à trois fois le minimum. Cette dernière règle est un choix du projet pour écarter les écarts suspects. En cas de GTIN dupliqué, on garde le plus petit prix puis le plus petit identifiant. Pour chaque produit, le tableau de bord compare les prix historiques chez le vendeur le moins cher du relevé. Il faut au moins deux dates ou heures distinctes chez ce vendeur, ce qui est le cas de 1 172 produits.

Parmi les 708 candidats de novembre, 135 avaient une fiche Open Beauty Facts. Les deux sélections ont 537 GTIN en commun, avec 165 baisses, 252 hausses et 120 prix inchangés. Les 1 388 autres GTIN de décembre étaient absents de la sélection de novembre. La couverture des sources et les filtres ont changé, donc cette différence ne mesure pas les lancements de produits sur le marché.

### Calcul des paniers avec Spark SQL

Les 734 nettoyants, 721 hydratants et 470 solaires donnent **248 730 580 combinaisons théoriques**. Ce sont des possibilités calculées à partir des prix, hors livraison, sans contrainte de boutique unique ni évaluation clinique de compatibilité.

`sql/updated_prices.sql` regroupe les produits de chaque étape par prix et compte leurs effectifs. Par exemple, deux nettoyants au même prix et trois crèmes au même prix représentent six duos pour un seul sous-total. Spark additionne les effectifs par sous-total puis applique le même calcul aux solaires. Il écrit 59 624 montants distincts en Parquet. La somme des effectifs doit être égale au produit des trois tailles de catégories. Streamlit reconstitue uniquement le panier demandé.

| Budget maximum | Paniers accessibles |
| ---: | ---: |
| 15 € | 2 491 |
| 20 € | 151 171 |
| 25 € | 1 536 529 |

Le premier panier coûte 11,11 €. Les volumes de paniers de novembre et décembre ne sont pas directement comparables. Le calcul de novembre limite chaque étape à 30 produits et celui de décembre utilise tous les produits validés.

Le bilan `data/work/choosme/2026-12-31.json` désigne le dossier de résultats par le champ `run`. On y retrouve les décisions par produit dans `controle/`, les offres, l’historique, le catalogue, la distribution, les budgets CSV et le plan Spark dans `plan.txt`. Le fichier de bilan est remplacé une fois tous les contrôles réussis.

Lors de cette exécution en mode `local[2]`, Spark a mis 35,76 s après démarrage, dont 5,56 s pour la distribution et les budgets. La collecte web et le traitement initial `--full` sont exclus de cette mesure. Le plan fait apparaître les redistributions `Exchange` des groupes de prix. Le parallélisme reste local sur deux threads.

## Traitement du relevé du 30 novembre 2026

1. `prepare.py` lit le CSV UTF-8 au point-virgule avec un schéma explicite et les noms multilignes. Le GTIN reste en texte pour conserver les zéros initiaux, les prix en décimaux à deux chiffres, le nombre de boutiques en entier et la date au format date. Les doublons exacts sont fusionnés. Un code avec des lignes contradictoires, une alerte de qualité ou des prix incohérents est exclu.
2. `prepare_openbeauty.py` lit les champs utiles, normalise les codes de 8, 12, 13 ou 14 chiffres sur 14 caractères et transforme les tableaux d’ingrédients en lignes avec `explode`. Le contrôle porte sur le format des codes. Les 85 744 fiches donnent 85 425 codes distincts utilisables et 608 376 occurrences d’ingrédients.
3. `join_datasets.py` vérifie l’unicité des clés Open Beauty Facts. La jointure gauche conserve les 3 259 produits propres sur 3 378, après 119 exclusions. Le taux vaut 555 codes retrouvés / 3 259 produits retenus, soit 17,03 %. Le nom peut être absent. Les textes d’ingrédients utilisent en priorité le français, puis le champ principal, puis l’anglais. On obtient 148 produits avec texte et 3 965 occurrences structurées dans la table de détail.
4. La sélection des catégories donne 1 363 références. Les filtres sur les intitulés retirent entre autres les soins de nuit, démaquillants pour les yeux et autobronzants. Il reste 1 284 produits dont 250 nettoyants, 290 hydratants et 168 solaires visage. Les autres catégories sont exclues du prix des paniers. Des crèmes teintées avec SPF peuvent rester classées en solaires. Les noms seuls ne permettent pas de valider un type de peau.
5. `generer_routines.py` trie chaque catégorie par prix puis GTIN. Garder les 30 premiers produits de chaque étape avant les deux jointures cartésiennes borne le calcul à 30 × 30 × 30, soit 27 000 paniers distincts. Cette sélection privilégie les petits budgets. Le script vérifie le nombre de combinaisons, l’unicité des identifiants et les sommes. Les prix minimums peuvent provenir de boutiques différentes et excluent la livraison.
6. `sql/catalog_summary.sql` résume les prix par étape avant les filtres sur les noms. `sql/routine_prices.sql` compte les paniers par prix. `sql/budgets.sql` additionne les effectifs pour les prix inférieurs ou égaux à chaque seuil. Streamlit utilise le cumul des mêmes effectifs pour tous les montants intermédiaires.

### Résultats de novembre

| Budget maximum | Paniers accessibles sur 27 000 |
| ---: | ---: |
| 15 € | 8 |
| 20 € | 4 159 |
| 25 € | 24 218 |

Le prix moyen est de 22,32 € et le maximum de 26,81 €. Passer de 20 € à 25 € ajoute 20 059 possibilités dans la sélection étudiée. Le premier panier associe The Saem à 3,59 €, Instituto Español à 4,05 € et Byphasse à 6,94 €, soit 14,58 €.

Les sorties complètes se trouvent sous `data/work/`. Le fichier `bilan.json` est publié à la fin d’une exécution réussie. Il détaille les volumes, les temps par étape et les budgets. Le dossier `budgets/` contient un fichier `part-*.csv`. Les dossiers `distribution/`, `routines/` et `catalogue_final_corrige/` contiennent les Parquet utilisés par Streamlit. Relancer le traitement complet régénère ces sorties.

### Exécution Spark de novembre

Le mode `local[2]` exécute deux tâches en parallèle sur une machine avec 1 Go de mémoire driver. La lecture du fichier gzip unique commence dans une seule partition. Les fiches sont ensuite réparties en huit partitions et mises en cache pour les contrôles et les exports. Les trois petites sélections limitent les données à combiner. La clé composée des trois GTIN fournit un identifiant stable sans tri global des 27 000 paniers.

Le plan `explain("formatted")` figure dans `data/work/plan.txt`. Spark calcule les comptes partiels par prix dans chaque partition, puis `Exchange` regroupe les résultats de même prix par hachage avant le compte final. Le plan initial prévoit huit partitions de redistribution. L’exécution adaptative peut en fusionner. Les temps du bilan couvrent les lectures, les contrôles et les écritures après la création de la session Spark. Ils dépendent de la machine et du cache.
