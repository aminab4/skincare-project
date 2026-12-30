# Routine skincare sous budget

**Module** Big Data & Programmation distribuées, IDBI S5  
**Binôme** [Votre nom] et [Nom de votre binôme]

## Question métier

Quelles routines de soin du visage peut-on composer selon les préférences de l’utilisateur et son budget total, à partir de prix observés chez des marchands qui livrent en France ?

L’utilisateur choisit son type de peau, une préférence de confort comme une texture légère, puis un budget en euros. L’application affiche jusqu’à trois routines, avec les produits dans l’ordre d’utilisation, le détail des prix par étape, le total et les enseignes du relevé. Le matin comprend un nettoyant, un hydratant et une protection solaire. Le soir réutilise le nettoyant et l’hydratant sans les compter deux fois dans le panier.

## Sources et champs

Nous téléchargeons un CSV public figé du baromètre ChooseMe. Il recense 3 378 références comparées dans 14 boutiques en ligne livrant en France le 30 novembre 2026. La licence CC BY 4.0 permet de réutiliser le relevé en citant sa provenance. Le fichier d’origine est conservé avec son empreinte SHA-256. [Baromètre ChooseMe](https://choosme.com/barometre-des-prix/noel-2026) · [Fiche data.gouv.fr](https://www.data.gouv.fr/datasets/prix-de-produits-de-beaute-et-de-parapharmacie-identiques-chez-des-boutiques-en-ligne-livrant-en-france-releve-du-30-novembre-2026)

| Table | Champs principaux | Utilisation |
| --- | --- | --- |
| Catalogue de prix | GTIN, produit, marque, catégorie, sous-catégorie, contenance, nombre de boutiques, prix minimum, médian et maximum, enseigne la moins chère, frais de port s’ils sont connus, date du relevé et signalement qualité | Identifier les produits, former les paniers et calculer les indicateurs |
| Fiches renseignées par le binôme | GTIN, étape confirmée, type de peau indiqué par le fabricant, préférence documentée, URL de la fiche, date de vérification | Appliquer les filtres de l’application sur un sous-ensemble documenté |

Le GTIN reste une chaîne pour conserver les zéros initiaux. Les prix sont des décimaux à deux chiffres après la virgule, le nombre de boutiques est un entier et la date a un type dédié. Les prix décrivent un relevé daté en France. Le total du panier est affiché hors livraison, car les frais dépendent des boutiques et de la commande. Seules les fiches documentées servent à la personnalisation. Si les filtres laissent trop peu de produits, l’application indique quelle étape manque.

## Traitement et résultats

PySpark lit, nettoie et enregistre le catalogue en Parquet. Spark SQL compte les produits par étape, calcule des indicateurs de prix et joint les fiches du binôme au catalogue par GTIN. Sur les produits documentés, Spark peut limiter les candidats par étape avant de calculer des paniers et de les classer par prix total. Streamlit lit des résultats exportés, affiche le nombre de routines dans le budget et présente un graphique du coût par étape.

Nous vérifierons à la main le total d’un panier et un indicateur Spark sur quelques lignes. Nous expliquerons les partitions et le rôle de l’opérateur `Exchange` dans le plan d’une agrégation, puis chacun rejouera les commandes de l’autre.

## Répartition du travail

| Membre | Travail | Résultat à partager |
| --- | --- | --- |
| Vous | Docker, téléchargement du relevé, schéma PySpark, nettoyage, Parquet et explication du plan Spark | Commandes rejouables, catalogue et bilan des lignes retirées |
| Votre binôme | Vérification des fiches produits et des liens, requêtes Spark SQL de classement, interface Streamlit | Fiches avec sources, résultats exportés et tableau de bord |
| Ensemble | Choix des profils et des filtres, calcul manuel, relecture du rapport et répétition | Validation croisée, rapport et démonstration à deux voix |

Après le TP Spark SQL et Parquet, tester d’abord sur l’échantillon, puis rejouer sur le relevé complet. Le rendu est prévu le samedi 2 janvier 2027.
