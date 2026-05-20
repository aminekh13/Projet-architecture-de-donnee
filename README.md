# 📰 News Big Data Platform

**Projet Architecture de Données — EMSI Casablanca · Filière IADATA · 2025/2026**

Plateforme Big Data distribuée qui collecte, stocke, transforme et analyse des
articles de presse marocains et internationaux pour identifier les tendances
médiatiques.

---

## 🏛️ Architecture

```
┌──────────────────┐    ┌──────────┐    ┌──────────────────────────────┐
│  Sites news      │    │ Scraper  │    │  Data Lake (MinIO S3)        │
│ Hespress / BBC   │───►│ batch +  │───►│  ┌────────┐ ┌────────┐ ┌────┐│
│ Al Jazeera ...   │    │ streaming│    │  │ Bronze │►│ Silver │►│Gold││
└──────────────────┘    └────┬─────┘    │  └────────┘ └────────┘ └─┬──┘│
                             │           └──────────────────────────┼───┘
                             ▼                                       │
                    ┌────────────────┐    ┌─────────────┐            │
                    │  Kafka (events)│───►│ Consumer→S3 │            │
                    └────────────────┘    └─────────────┘            │
                                                                     ▼
              ┌──────────────────┐    ┌────────────────┐  ┌──────────────────┐
              │ Airflow          │───►│  Spark         │─►│ Postgres (DWH)   │
              │ (orchestration)  │    │ (ETL Médaillon)│  │ gold_* + govern. │
              └──────────────────┘    └────────────────┘  └────────┬─────────┘
                       │                                            │
                       ▼                                            ▼
              ┌──────────────────┐                         ┌──────────────────┐
              │ Great Expectations│                         │ Streamlit dashboard
              │ (qualité)        │                         │ (visualisation)  │
              └──────────────────┘                         └──────────────────┘
```

### Composants & technos

| Brique | Techno | Rôle |
|--------|--------|------|
| **Sources** | Python + BeautifulSoup + feedparser | Scraping HTML / RSS |
| **Ingestion batch** | scheduler Airflow horaire | scraping programmé → bronze |
| **Ingestion streaming** | Kafka + producer/consumer Python | événements en temps réel |
| **Data Lake** | MinIO (S3-compat) | buckets `bronze`/`silver`/`gold`/`quarantine` |
| **Architecture Médaillon** | Spark 3.5 (PySpark) | Bronze→Silver→Gold |
| **Transformations** | PySpark (nettoyage HTML, langdetect, dédup, tokenize) | |
| **Orchestration** | Apache Airflow 2.10 | DAGs horaire + quotidien |
| **Data Warehouse** | PostgreSQL 15 | tables `gold_*` analytiques |
| **Qualité** | scripts Python (3 dimensions) | `governance.quality_runs` |
| **Gouvernance** | tables `governance.*` | catalogue + lineage |
| **Visualisation** | Streamlit + Plotly | 4 onglets (overview / tendances / qualité / gouvernance) |

---

## 🚀 Démarrage rapide

### Prérequis
- Docker + Docker Compose v2
- 6 Go de RAM libre, ~10 Go disque

### Lancement

```bash
cp .env.example .env
docker compose build
docker compose up -d
```

Vérifier que tout tourne :
```bash
docker compose ps
```

### Accès aux UIs

| Service | URL | Login |
|---------|-----|-------|
| Console MinIO | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Airflow | http://localhost:8081 | `admin` / `admin` |
| Spark Master | http://localhost:8080 | — |
| Dashboard Streamlit | http://localhost:8501 | — |
| Postgres | `localhost:5432` | `news` / `news123` (db `newsdwh`) |

### Premier lancement

1. Aller sur **Airflow** → activer le DAG `news_pipeline_hourly` (déjà activé)
   et cliquer "Trigger DAG" pour ne pas attendre l'heure.
2. Suivre l'exécution : `batch_scrape` → `bronze_to_silver` → `silver_to_gold`
   → `data_quality` → `publish_metrics`.
3. Ouvrir **MinIO** : vérifier que les buckets se remplissent.
4. Ouvrir **Streamlit** : les graphiques apparaissent dès que Gold est peuplé.

---

## 📂 Structure du repo

```
news-platform/
├── docker-compose.yml         # orchestration globale
├── .env.example               # variables
├── README.md                  # ce fichier
│
├── scrapers/                  # 1. Data Sources + Ingestion
│   ├── base_scraper.py        #    classe abstraite + modèle Article
│   ├── hespress_scraper.py    #    site marocain
│   ├── bbc_scraper.py         #    international (RSS)
│   ├── aljazeera_scraper.py
│   └── main.py                #    MODE=batch | streaming
│
├── streaming/                 # 2. Consumer Kafka → Bronze
│   └── consumer.py
│
├── spark_jobs/                # 4+5. Architecture Médaillon
│   ├── bronze_to_silver.py    #    nettoyage HTML, langue, dédup
│   └── silver_to_gold.py      #    agrégats + chargement DWH
│
├── airflow/                   # 6. Orchestration
│   ├── Dockerfile
│   └── dags/
│       ├── news_pipeline_dag.py       # horaire
│       └── daily_quality_dag.py       # quotidien
│
├── warehouse/                 # 7. Data Warehouse
│   └── init.sql               #    tables governance.* + commentaires
│
├── quality/                   # 9. Qualité
│   └── run_checks.py          #    complétude / cohérence / validité
│
├── governance/                # 10. Gouvernance
│   └── POLICIES.md
│
├── dashboard/                 # 8. Visualisation
│   ├── Dockerfile
│   └── app.py                 #    Streamlit 4 onglets
│
└── docs/
    ├── rapport.md             # rapport académique
    └── architecture.md
```

---

## 🔄 Mapping cahier des charges → implémentation

| Exigence | Où c'est implémenté |
|----------|--------------------|
| 1. Data Sources (scraping) | `scrapers/` (BeautifulSoup + feedparser) |
| 2. Ingestion batch + streaming | Airflow DAG (batch) + Kafka producer/consumer (streaming) |
| 3. Data Lake | MinIO, buckets `bronze` / `silver` / `gold` / `quarantine` |
| 4. Architecture Médaillon | Bronze JSONL → Silver parquet → Gold parquet + DWH |
| 5. Transformation données | `spark_jobs/bronze_to_silver.py` (Python + Spark) |
| 6. Orchestration | Airflow DAGs |
| 7. Data Warehouse | Postgres `gold_articles_par_*`, `gold_dim_articles` |
| 8. Visualisation | Streamlit (`http://localhost:8501`) |
| 9. Qualité données | `quality/run_checks.py` (3 dimensions, 7 tests) |
| 10. Gouvernance | Schéma Postgres `governance.*` + `POLICIES.md` |

---

## 🧪 Tests rapides

**Scraper isolé (sans Docker)** :
```bash
cd scrapers
pip install -r requirements.txt
MODE=batch KAFKA_BOOTSTRAP=localhost:29092 python main.py
```

**Job Spark à la main** :
```bash
docker compose exec spark spark-submit \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark_jobs/bronze_to_silver.py
```

**Vérifier la qualité** :
```bash
docker compose exec airflow-webserver python /opt/quality/run_checks.py
```

**Requête DWH** :
```bash
docker compose exec postgres psql -U news -d newsdwh -c \
  "SELECT source, SUM(nb_articles) FROM gold_articles_par_source GROUP BY source;"
```

---

## 🛑 Arrêt / nettoyage

```bash
docker compose down              # arrêt
docker compose down -v           # arrêt + suppression des volumes (perte de données)
```

---

## ⚠️ Limites connues / améliorations

- Sélecteurs HTML cassent si les sites changent leur markup → idéalement passer
  par les sitemaps officiels ou un service comme `newspaper3k`.
- Pas de gestion de schéma avec Delta Lake / Iceberg — on perd ACID sur les
  parquets bruts. Upgrade naturel : Delta Lake sur MinIO.
- Spark tourne en standalone single-worker, pas adapté à un volume réel.
- Pas d'authentification sur Streamlit/Airflow exposés — à isoler derrière un
  reverse-proxy en prod.

---

## 👥 Auteurs

EMSI Casablanca — Filière IADATA — Promotion 2025/2026

## 📄 Licence

Projet académique. Code sous licence MIT. Le contenu scrapé reste la propriété
de ses éditeurs ; aucune redistribution.
