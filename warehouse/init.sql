-- =====================================================================
-- Data Warehouse : initialisation
-- Les tables gold_* sont écrasées par Spark à chaque cycle (mode overwrite).
-- On crée des vues utiles pour le dashboard et un schéma de gouvernance.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS governance;

-- Catalogue de données (data dictionary)
CREATE TABLE IF NOT EXISTS governance.data_catalog (
    table_name        TEXT PRIMARY KEY,
    layer             TEXT NOT NULL,                  -- bronze / silver / gold
    owner             TEXT NOT NULL DEFAULT 'iadata',
    description       TEXT,
    pii               BOOLEAN DEFAULT false,
    retention_days    INT DEFAULT 365,
    refresh_cadence   TEXT,                           -- hourly / daily / on_demand
    last_audited_at   TIMESTAMPTZ DEFAULT now()
);

INSERT INTO governance.data_catalog
  (table_name, layer, description, refresh_cadence) VALUES
  ('bronze.articles_raw',          'bronze', 'Articles bruts JSONL collectés par scraping (HTML conservé)', 'hourly'),
  ('silver.articles',              'silver', 'Articles nettoyés, langue détectée, dédupliqués',            'hourly'),
  ('gold_articles_par_jour',       'gold',   'Volume d''articles par jour',                                'hourly'),
  ('gold_articles_par_source',     'gold',   'Volume d''articles par source et jour',                      'hourly'),
  ('gold_articles_par_categorie',  'gold',   'Volume d''articles par catégorie',                           'hourly'),
  ('gold_articles_par_langue',     'gold',   'Distribution par langue',                                    'hourly'),
  ('gold_top_mots_cles',           'gold',   'Top 200 mots-clés par jour (TF)',                            'hourly'),
  ('gold_dim_articles',            'gold',   'Table dimensionnelle d''articles (exploration)',             'hourly')
ON CONFLICT (table_name) DO NOTHING;

-- Traçabilité (data lineage)
CREATE TABLE IF NOT EXISTS governance.lineage (
    id            SERIAL PRIMARY KEY,
    source_table  TEXT NOT NULL,
    target_table  TEXT NOT NULL,
    job           TEXT NOT NULL,
    transformations TEXT,
    created_at    TIMESTAMPTZ DEFAULT now()
);

INSERT INTO governance.lineage (source_table, target_table, job, transformations) VALUES
  ('bronze.articles_raw', 'silver.articles',           'bronze_to_silver.py', 'strip_html, lang_detect, normalize, dedupe'),
  ('silver.articles',     'gold_articles_par_jour',    'silver_to_gold.py',   'GROUP BY dt'),
  ('silver.articles',     'gold_articles_par_source',  'silver_to_gold.py',   'GROUP BY source, dt'),
  ('silver.articles',     'gold_articles_par_categorie','silver_to_gold.py',  'GROUP BY category, source'),
  ('silver.articles',     'gold_articles_par_langue',  'silver_to_gold.py',   'GROUP BY language, dt'),
  ('silver.articles',     'gold_top_mots_cles',        'silver_to_gold.py',   'tokenize + GROUP BY mot, dt'),
  ('silver.articles',     'gold_dim_articles',         'silver_to_gold.py',   'projection');

-- Journal des contrôles qualité
CREATE TABLE IF NOT EXISTS governance.quality_runs (
    id              SERIAL PRIMARY KEY,
    run_ts          TIMESTAMPTZ DEFAULT now(),
    check_name      TEXT NOT NULL,
    layer           TEXT NOT NULL,
    dimension       TEXT NOT NULL,        -- completeness / consistency / validity
    rows_checked    BIGINT,
    rows_failed     BIGINT,
    success         BOOLEAN,
    details         JSONB
);
