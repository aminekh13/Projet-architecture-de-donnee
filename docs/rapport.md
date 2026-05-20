# Rapport — Projet Architecture de Données
**News Big Data Platform : collecte, traitement et analyse d'articles de presse**
EMSI Casablanca · Filière IADATA · Année universitaire 2025/2026

---

## 1. Contexte & objectifs

Les médias en ligne publient chaque jour des milliers d'articles. Exploiter ce flux
permet d'identifier des tendances, d'analyser des thèmes dominants et de suivre
l'actualité en temps réel. Le projet consiste à concevoir une plateforme Big Data
**distribuée** capable de :

1. **Collecter** automatiquement des articles depuis plusieurs sites
   (marocains et internationaux) — *web scraping*.
2. **Stocker** ces données dans un Data Lake conservant l'historique brut.
3. **Transformer** progressivement les données (architecture Médaillon).
4. **Analyser** pour produire des indicateurs et tableaux de bord.
5. **Garantir** la qualité et la gouvernance.

## 2. Architecture cible

L'architecture retenue est une architecture lakehouse moderne avec deux modes
d'ingestion parallèles (batch + streaming) qui convergent vers le Data Lake :

```
Sites web ──► Scrapers ──┬─► (batch) ─────────────► MinIO/bronze
                         └─► (streaming via Kafka) ► MinIO/bronze/streaming
                                                          │
                                            Spark (Bronze→Silver→Gold)
                                                          │
                                                  Postgres (DWH)
                                                  │
                                          Airflow orchestre tout
                                                  │
                                          Streamlit visualise
```

### 2.1 Choix technologiques

| Domaine | Choix | Justification |
|---------|-------|---------------|
| Scraping | Python + BeautifulSoup + feedparser | léger, suffisant pour des sites publics, lecture RSS quand disponible |
| Ingestion streaming | Kafka | standard industrie, découplage producteur/consommateur, replay possible |
| Data Lake | MinIO | S3-compatible, gratuit, déploiement local en 1 conteneur, prêt à migrer vers AWS S3 |
| Traitement | Apache Spark | distribué, supporte parquet, idéal pour pipelines ETL |
| DWH | PostgreSQL | mature, gratuit, suffisant pour le volume analytique du projet ; passage à ClickHouse/BigQuery possible |
| Orchestration | Apache Airflow | référence du marché, planification + monitoring + retries |
| Visualisation | Streamlit + Plotly | itération rapide en Python, intégration directe avec Postgres |
| Qualité | scripts Python custom | légèreté ; Great Expectations possible en upgrade |
| Conteneurisation | Docker + Compose | reproductibilité totale, un seul `docker compose up` |

### 2.2 Architecture Médaillon

| Couche | Format | Contenu | Transformations |
|--------|--------|---------|-----------------|
| **Bronze** | JSONL | données brutes incluant `raw_html` | aucune |
| **Silver** | Parquet partitionné `source/dt` | données nettoyées | suppression HTML, détection langue, normalisation, déduplication par `article_id` |
| **Gold** | Parquet + tables Postgres | tables analytiques | agrégations (jour, source, catégorie, langue, top mots-clés) |

Les articles rejetés en Silver vont dans le bucket `quarantine/` avec leur
`reject_reason` — ils restent inspectables sans polluer Silver.

## 3. Mise en œuvre

### 3.1 Scraping

Trois scrapers concrets héritent d'une classe abstraite `BaseScraper` qui
encapsule :
- session HTTP avec User-Agent identifiant le bot académique
- retry exponentiel (`tenacity`)
- modèle `Article` (`dataclass`) avec ID stable = `sha1(url)`
- helpers de nettoyage

Sites couverts : **Hespress** (FR/marocain), **BBC** (RSS), **Al Jazeera** (EN).

Deux modes :
- `MODE=batch` : scrape, écrit un JSONL par site et l'uploade en bronze.
- `MODE=streaming` : boucle infinie, chaque nouvel article est publié sur Kafka
  (`news.articles.raw`).

### 3.2 Ingestion streaming

Un **producer** (les scrapers en mode streaming) publie chaque article comme
événement JSON sur Kafka. Un **consumer** dédié bufferise par micro-batch
(100 events ou 60 s) et écrit en bronze selon le chemin
`streaming/<source>/dt=YYYY-MM-DD/hour=HH/<ts>.jsonl`.

Pourquoi micro-batch ? Écrire chaque event isolé créerait des milliers de
petits fichiers (anti-pattern S3/Spark). Le micro-batch maintient la latence
faible tout en gardant des fichiers exploitables par Spark.

### 3.3 Transformations Spark

**Bronze → Silver** (`bronze_to_silver.py`) :
- lecture récursive de tous les `.jsonl` bronze (batch + streaming),
- suppression des balises HTML (regex + nettoyage espaces),
- détection langue via `langdetect` (UDF Spark),
- création d'une colonne `dt` à partir de `published_at` (fallback `scraped_at`),
- filtre qualité dur : `title`, `content` (≥ 50 caractères), `url` obligatoires,
- déduplication par `article_id` (garde le `scraped_at` le plus récent via
  fenêtre Spark),
- écriture parquet partitionnée par `source` et `dt`.

**Silver → Gold** (`silver_to_gold.py`) produit 6 tables :
1. `articles_par_jour`
2. `articles_par_source`
3. `articles_par_categorie`
4. `articles_par_langue`
5. `top_mots_cles` (top 200/jour, TF simple, avec stopwords FR/EN/AR)
6. `dim_articles` (table dimensionnelle pour exploration libre)

Chaque table est écrite à la fois en parquet (Gold du lake) et dans Postgres
(DWH, via JDBC en mode overwrite).

### 3.4 Orchestration Airflow

**DAG horaire** `news_pipeline_hourly` :
```
batch_scrape → bronze_to_silver → silver_to_gold → data_quality → publish_metrics
```
Retries automatiques (2 fois, délai 5 min). Un seul run à la fois
(`max_active_runs=1`).

**DAG quotidien** `news_daily_quality_report` : agrégat de la qualité des
dernières 24 h.

### 3.5 Data Warehouse

Postgres héberge :
- les tables `gold_*` écrasées à chaque cycle Spark (mode `overwrite`) — choix
  délibéré : on garde l'historique côté Gold parquet (lake), le DWH sert de
  vitrine "dernier état connu",
- le schéma `governance` (catalogue, lineage, journal qualité).

### 3.6 Qualité des données

Sept contrôles, trois dimensions :

| Dimension | Contrôle | Seuil |
|-----------|----------|-------|
| Complétude | titre présent (≥5 char) | 0 échec |
| Complétude | date publication présente | tolérance 30 % (certains sites n'exposent pas la date) |
| Validité | contenu ≥ 50 caractères | 0 échec |
| Cohérence | `article_id` unique | 0 échec |
| Cohérence | `published_at ≤ scraped_at` | 0 échec |
| Validité | URL bien formée `http(s)://` | 0 échec |
| Validité | langue ∈ {fr, en, ar, es, de, it, pt, ru} | 0 échec |
| Cohérence | total Gold = total Silver | exact |

Tous les runs sont écrits dans `governance.quality_runs` avec timestamp,
nombre de lignes contrôlées/échouées et statut.

### 3.7 Gouvernance

Tables `governance.data_catalog` et `governance.lineage` documentent chaque
dataset et chaque transformation. Le dashboard expose ces informations dans
l'onglet **Gouvernance**.

### 3.8 Visualisation

Streamlit, 4 onglets :
1. **Vue d'ensemble** — KPIs (totaux, sources, langues), courbe quotidienne,
   pie sources, bars langues.
2. **Tendances & mots-clés** — top 50 mots-clés, treemap des catégories,
   table des derniers articles avec liens cliquables.
3. **Qualité** — historique des runs, taux de réussite par dimension, taux
   d'échec par contrôle.
4. **Gouvernance** — catalogue + lineage.

## 4. Résultats

À partir d'un démarrage à froid :
- premier cycle Airflow = 5–10 min selon la charge des sites cibles,
- ~50–100 articles ingérés par cycle (3 sources × 20–30 articles, beaucoup de
  doublons après quelques cycles → la dédup joue à plein),
- le dashboard se peuple immédiatement après le premier `silver_to_gold`.

## 5. Limites & perspectives

| Limite actuelle | Évolution proposée |
|-----------------|---------------------|
| Sélecteurs HTML fragiles | passer par sitemaps + parser `newspaper3k` ou `trafilatura` |
| Parquet sans ACID | passer à **Delta Lake** ou **Apache Iceberg** |
| Spark single-worker | cluster réel (k8s + Spark Operator) |
| Pas de détection de doublons sémantiques | hash MinHash sur n-grams ou embeddings (sentence-transformers) |
| Pas d'analyse de sentiment | ajout d'un étage NLP en Silver→Gold (HuggingFace) |
| Pas de SSO | Keycloak devant Airflow / Streamlit / MinIO |
| Mots-clés via TF simple | TF-IDF ou modèles topic (BERTopic) |
| Pas de détection de fake news | classifier supervisé en Gold (objectif explicite du sujet) |

## 6. Conclusion

La plateforme livre **toutes les briques exigées** par le cahier des charges
(scraping, ingestion duale, Data Lake, Médaillon, ETL Spark, Airflow, DWH,
visualisation, qualité, gouvernance) dans une stack 100 % open-source
déployable d'une seule commande. L'architecture est conçue pour passer à
l'échelle sans réécriture majeure : MinIO ↔ S3, Postgres ↔ Snowflake/BigQuery,
Spark standalone ↔ Spark sur Kubernetes.

---

**Annexes** : tous les fichiers sources sont dans le repo, `README.md` détaille
l'exécution pas à pas.
