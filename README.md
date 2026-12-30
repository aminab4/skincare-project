# Routine skincare sous budget

Projet de démarrage pour le module Big Data & Programmation distribuées. Le traitement Spark produit un catalogue nettoyé et des indicateurs de prix. La [fiche de cadrage](FICHE_PROJET.md) fixe la question métier et la répartition du travail.

## Démarrer sous Windows

Ouvrez Docker Desktop et lancez ces commandes PowerShell depuis le dossier du projet. Le conteneur fournit Python, Java et Apache Spark 4.1.3. Il utilise `local[2]`, soit deux threads de calcul dans un seul conteneur.

```powershell
docker compose build spark
docker compose run --rm spark
```

Ce premier passage utilise les produits fictifs de `data/samples/chooseme.csv`. Le terminal indique le nombre de lignes traitées, le plan de l’agrégation et les résultats. Dans le plan, `Exchange` correspond à une redistribution des données entre partitions, ici notamment pour regrouper les produits par étape.

Calcul manuel sur l’échantillon. Après retrait du doublon et du GTIN invalide, les deux nettoyants coûtent 8 € et 12 €. La moyenne vaut `(8 + 12) / 2 = 10 €`. Le prix minimum vaut 8 € et un seul des deux produits a des frais de livraison inconnus. Le CSV agrégé doit donner `nettoyant,2,8.00,10.00,1`.

## Traiter le relevé complet

Le téléchargement requiert Python accessible avec `py`. Il récupère une copie du fichier publié par ChooseMe. Le calcul Spark utilise ensuite cette copie locale.

```powershell
py src/fetch_chooseme.py
docker compose run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=8 /app/src/prepare.py --input /app/data/raw/chooseme_2026-11-30.csv --output /app/data/work/full
```

| Sortie | Contenu |
| --- | --- |
| `data/raw/chooseme_2026-11-30.csv` | CSV d’origine du relevé, 3 378 lignes hors en-tête |
| `data/work/sample/catalog.parquet` ou `data/work/full/catalog.parquet` | Catalogue nettoyé, avec une ligne par GTIN et une étape de routine candidate lorsqu’elle est identifiable par la catégorie |
| `data/work/sample/catalog_summary/` ou `data/work/full/catalog_summary/` | Agrégats par étape, dans le fichier `part-*.csv` écrit par Spark |

Le script lit le CSV au point-virgule avec un schéma texte explicite et gère les noms de produit qui occupent plusieurs lignes dans le fichier. Il convertit les prix à virgule en décimaux, le nombre de boutiques en entier et la date en `date`. Il écarte les lignes signalées par la source, les identifiants ou prix invalides et les observations contradictoires pour un même GTIN. Les doublons identiques sont fusionnés et les frais inconnus restent vides. La catégorie marchande sert à repérer les candidats. Elle peut contenir des erreurs, donc l’étape est confirmée sur les fiches destinées à l’application.

Résultat du traitement complet vérifié. Spark conserve 3 259 produits après exclusion des 119 signalements qualité. Parmi les références retenues, 257 correspondent à la catégorie des nettoyants, 356 à celle des hydratants et 174 à celle des solaires visage. Le plan lit le Parquet sur deux partitions dans cette exécution, puis `Exchange` redistribue les résultats partiels par `routine_step` pour l’agrégation finale.

## Données

Source et attribution requise. Baromètre des prix ChooseMe, relevé du 30 novembre 2026, publié sous licence CC BY 4.0. Les prix sont en euros TTC, relevés chez 14 boutiques qui livrent en France. Ils représentent les prix affichés à la date du relevé. Le catalogue nettoyé est une transformation de ce fichier. [Publication et téléchargement](https://choosme.com/barometre-des-prix/noel-2026) · [Fiche data.gouv.fr](https://www.data.gouv.fr/datasets/prix-de-produits-de-beaute-et-de-parapharmacie-identiques-chez-des-boutiques-en-ligne-livrant-en-france-releve-du-30-novembre-2026)

Empreinte SHA-256 du CSV vérifié le 13 décembre 2026. `2f3fe7c505cbed4e3e8df45cb318a13c25920abcbd56f0fc7994e897051c2958`

## Suite du binôme

Le catalogue fournit les prix et les boutiques. Le fichier `product_profiles.csv` aura une ligne par GTIN avec les champs `gtin`, `routine_step`, `skin_types`, `preferences`, `source_url` et `verified_on`. Les champs `skin_types` et `preferences` peuvent contenir plusieurs valeurs séparées par `|`. Ils reprennent les indications de la fiche fabricant. Une valeur inconnue reste vide. Pour un premier essai, couvrir les trois étapes pour un même type de peau afin de tester plusieurs budgets. Utiliser le relevé du 30 novembre comme référence de prix hors livraison dans les résultats.

L’étape suivante après le TP est de joindre ces fiches au Parquet en Spark SQL, calculer les paniers et exporter les résultats pour Streamlit. Les deux membres peuvent alors vérifier un total à la main et rejouer la chaîne, puis préparer le rapport et la démonstration.

## Rendu du module

- Dépôt ou archive avec le code PySpark, les requêtes SQL, le script Streamlit et les commandes requises pour reproduire le traitement et lancer l’application.
- Rapport court, de 4 à 6 pages selon la longueur suggérée, avec les données, les choix de traitement, le calcul manuel, les résultats et leurs limites.
- Démonstration d’environ 8 minutes avec un traitement sur l’échantillon, le plan Spark et le tableau de bord. Les deux membres prennent la parole.
- Envoi au plus tard le samedi 2 janvier 2027 à `m.kassou1@uae.ac.ma`, avec le titre du projet et les deux noms.
