# Gouvernance des données — News Big Data Platform

## 1. Propriété & responsabilités

| Couche | Owner | Stewards |
|--------|-------|----------|
| Bronze | Équipe Data Engineering | équipe IADATA |
| Silver | Équipe Data Engineering | équipe IADATA |
| Gold / DWH | Équipe Data Analytics | équipe IADATA |

## 2. Catalogue de données

Le catalogue est stocké dans `governance.data_catalog` (Postgres). Il liste pour
chaque dataset : couche, owner, description, cadence de rafraîchissement,
rétention, présence de PII.

Visible dans l'onglet **Gouvernance** du dashboard Streamlit.

## 3. Traçabilité (lineage)

Table `governance.lineage` : chaque flux source→cible→job→transformations.

```
bronze.articles_raw ──► silver.articles ──► gold_*
       (scrapers)        (bronze_to_silver) (silver_to_gold)
```

## 4. Qualité

Cf. `quality/run_checks.py`. Trois dimensions :

| Dimension     | Exemples de tests |
|---------------|-------------------|
| Complétude    | titre non vide, contenu ≥ 50 caractères, date présente |
| Cohérence     | `article_id` unique, `published_at ≤ scraped_at`, totaux Gold = Silver |
| Validité      | URL `http(s)://`, langue dans `{fr, en, ar, ...}` |

Résultats persistés dans `governance.quality_runs`.

## 5. Conformité & éthique

- **Robots.txt** : chaque scraper respecte les délais et le User-Agent identifie
  clairement le bot académique.
- **PII** : aucun champ PII personnel collecté (auteur publié = donnée publique).
- **Droit d'auteur** : usage strictement académique, contenu non redistribué.
- **Rétention** : Bronze 365 jours, Silver 180 jours, Gold indéfini (agrégats).

## 6. Sécurité

- Credentials MinIO / Postgres dans `.env` (non commité).
- Réseau Docker isolé (`newsnet`).
- En production : activer TLS sur MinIO et auth Kafka SASL/SSL.

## 7. Cycle de vie

| Étape | Fréquence | DAG |
|-------|-----------|-----|
| Scraping batch | horaire | `news_pipeline_hourly` |
| Streaming      | continu | services `stream-producer` / `stream-consumer` |
| Bronze→Silver  | horaire | `news_pipeline_hourly` |
| Silver→Gold    | horaire | `news_pipeline_hourly` |
| Contrôles qualité | horaire + quotidien | `news_pipeline_hourly`, `news_daily_quality_report` |
