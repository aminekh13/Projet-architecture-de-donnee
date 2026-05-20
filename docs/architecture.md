# Architecture détaillée

## Diagramme de flux complet

```
                              ┌─────────────────────────────────┐
                              │     SITES D'ACTUALITÉ           │
                              │  Hespress.fr   BBC.com          │
                              │  AlJazeera.com (+ extensibles)  │
                              └────────────┬────────────────────┘
                                           │  HTTP/HTTPS
                                           ▼
            ┌────────────────────────────────────────────────────────────┐
            │                    SCRAPERS PYTHON                          │
            │  base_scraper.py · hespress · bbc · aljazeera               │
            │                                                              │
            │   MODE=batch                 MODE=streaming                  │
            │   (cron Airflow horaire)     (boucle permanente)             │
            └─────────┬────────────────────────────────┬───────────────────┘
                      │                                 │ events JSON
                      │ JSONL direct                    ▼
                      │                          ┌────────────┐
                      │                          │   KAFKA    │
                      │                          │ topic:     │
                      │                          │ news.      │
                      │                          │ articles.  │
                      │                          │ raw        │
                      │                          └─────┬──────┘
                      │                                │
                      │                                ▼
                      │                          ┌─────────────┐
                      │                          │  Consumer   │
                      │                          │  Python     │
                      │                          │  (micro-    │
                      │                          │  batch 100  │
                      │                          │  ou 60s)    │
                      │                          └──────┬──────┘
                      │                                 │
                      ▼                                 ▼
            ┌──────────────────────────────────────────────────────────┐
            │              MINIO (S3-compatible)                       │
            │  ┌──────────────────────────────────────────────────┐   │
            │  │ bucket: bronze/                                   │   │
            │  │   <source>/dt=YYYY-MM-DD/HHMMSS.jsonl  (batch)    │   │
            │  │   streaming/<source>/dt=.../hour=.../...jsonl     │   │
            │  └──────────────────────────────────────────────────┘   │
            │  ┌──────────────────────────────────────────────────┐   │
            │  │ bucket: silver/articles/                          │   │
            │  │   source=.../dt=.../part-*.parquet                │   │
            │  └──────────────────────────────────────────────────┘   │
            │  ┌──────────────────────────────────────────────────┐   │
            │  │ bucket: gold/  +  bucket: quarantine/             │   │
            │  └──────────────────────────────────────────────────┘   │
            └────┬─────────────────────────────────────────────────────┘
                 │  s3a://...
                 ▼
            ┌──────────────────────────────────────────────────────────┐
            │                       SPARK 3.5                          │
            │  bronze_to_silver.py     silver_to_gold.py               │
            │  - strip HTML             - groupby (jour/source/lang/   │
            │  - lang detect              cat/mot)                     │
            │  - dedupe sur article_id  - écrit parquet + JDBC Postgres│
            └────┬─────────────────────────────────┬───────────────────┘
                 │                                  │ JDBC
                 │                                  ▼
                 │                          ┌──────────────────────────┐
                 │                          │       POSTGRES (DWH)     │
                 │                          │  gold_articles_par_jour  │
                 │                          │  gold_articles_par_source│
                 │                          │  gold_articles_par_*     │
                 │                          │  gold_dim_articles       │
                 │                          │  governance.data_catalog │
                 │                          │  governance.lineage      │
                 │                          │  governance.quality_runs │
                 │                          └──────────┬───────────────┘
                 │                                     │
                 ▼                                     ▼
       ┌──────────────────┐                  ┌───────────────────────┐
       │  AIRFLOW         │                  │ STREAMLIT DASHBOARD   │
       │  DAG horaire     │                  │ Overview / Tendances  │
       │  DAG quotidien   │                  │ Qualité / Gouvernance │
       │  http :8081      │                  │ http :8501            │
       └──────────────────┘                  └───────────────────────┘
```

## Modèle de données

### Article (schéma canonique, partagé partout)

```
article_id      string  PK  (sha1 de url, stable)
url             string
title           string
source          string  (hespress|bbc|aljazeera|...)
author          string  nullable
category        string  nullable
published_at    string  (ISO 8601, nullable)
scraped_at      string  (ISO 8601, toujours rempli)
content         text
language        string  (ajouté en Silver)
tags            array<string>
raw_html        text    (Bronze uniquement)
```

### Tables Gold (DWH)

```
gold_articles_par_jour      (dt, nb_articles)
gold_articles_par_source    (source, dt, nb_articles)
gold_articles_par_categorie (category, source, nb_articles)
gold_articles_par_langue    (language, dt, nb_articles)
gold_top_mots_cles          (dt, mot, frequence, rang)
gold_dim_articles           (article_id, title, source, category,
                             language, author, published_at_ts,
                             scraped_at_ts, url, dt, content_length)
```

### Tables Gouvernance

```
governance.data_catalog   (table_name, layer, owner, description,
                            pii, retention_days, refresh_cadence,
                            last_audited_at)
governance.lineage         (source_table, target_table, job,
                            transformations, created_at)
governance.quality_runs    (run_ts, check_name, layer, dimension,
                            rows_checked, rows_failed, success,
                            details JSONB)
```
