-- =============================================================================
-- Data Warehouse - Initialisation des tables analytiques
-- Schéma : star schema (faits + dimensions)
-- =============================================================================

-- Création des schémas
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- =============================================================================
-- TABLE DE FAITS : articles
-- =============================================================================
CREATE TABLE IF NOT EXISTS analytics.fact_articles (
    article_id      SERIAL PRIMARY KEY,
    url             TEXT UNIQUE NOT NULL,
    title           TEXT,
    author          VARCHAR(255),
    publication_date DATE,
    category        VARCHAR(100),
    content         TEXT,
    content_length  INTEGER,
    language        VARCHAR(10),
    source          VARCHAR(100),
    country         VARCHAR(50),
    scraped_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fact_articles_date ON analytics.fact_articles(publication_date);
CREATE INDEX IF NOT EXISTS idx_fact_articles_source ON analytics.fact_articles(source);
CREATE INDEX IF NOT EXISTS idx_fact_articles_category ON analytics.fact_articles(category);

-- =============================================================================
-- TABLES ANALYTIQUES (agrégées)
-- =============================================================================

-- 1. Articles par jour
CREATE TABLE IF NOT EXISTS analytics.articles_par_jour (
    date_jour       DATE PRIMARY KEY,
    nb_articles     INTEGER NOT NULL,
    nb_sources      INTEGER,
    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Articles par source
CREATE TABLE IF NOT EXISTS analytics.articles_par_source (
    id              SERIAL PRIMARY KEY,
    source          VARCHAR(100) NOT NULL,
    date_jour       DATE NOT NULL,
    nb_articles     INTEGER NOT NULL,
    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(source, date_jour)
);

-- 3. Articles par catégorie/thème
CREATE TABLE IF NOT EXISTS analytics.articles_par_theme (
    id              SERIAL PRIMARY KEY,
    category        VARCHAR(100) NOT NULL,
    date_jour       DATE NOT NULL,
    nb_articles     INTEGER NOT NULL,
    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(category, date_jour)
);

-- 4. Articles par pays
CREATE TABLE IF NOT EXISTS analytics.articles_par_pays (
    id              SERIAL PRIMARY KEY,
    country         VARCHAR(50) NOT NULL,
    date_jour       DATE NOT NULL,
    nb_articles     INTEGER NOT NULL,
    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(country, date_jour)
);

-- 5. Top mots-clés
CREATE TABLE IF NOT EXISTS analytics.top_keywords (
    id              SERIAL PRIMARY KEY,
    keyword         VARCHAR(100) NOT NULL,
    date_jour       DATE NOT NULL,
    frequency       INTEGER NOT NULL,
    language        VARCHAR(10),
    updated_at      TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(keyword, date_jour, language)
);

-- =============================================================================
-- TABLE DE QUALITÉ DE DONNÉES
-- =============================================================================
CREATE TABLE IF NOT EXISTS analytics.data_quality_log (
    id              SERIAL PRIMARY KEY,
    test_name       VARCHAR(100) NOT NULL,
    dimension       VARCHAR(50),       -- complétude / cohérence / validité
    status          VARCHAR(20),       -- PASS / FAIL / WARNING
    records_tested  INTEGER,
    records_failed  INTEGER,
    details         TEXT,
    executed_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- TABLE DE LINEAGE (Gouvernance)
-- =============================================================================
CREATE TABLE IF NOT EXISTS analytics.data_lineage (
    id              SERIAL PRIMARY KEY,
    pipeline_name   VARCHAR(100),
    source_layer    VARCHAR(50),       -- bronze / silver / gold
    target_layer    VARCHAR(50),
    records_in      INTEGER,
    records_out     INTEGER,
    status          VARCHAR(20),
    executed_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =============================================================================
-- Vue pratique pour le dashboard
-- =============================================================================
CREATE OR REPLACE VIEW analytics.v_articles_summary AS
SELECT 
    source,
    country,
    publication_date,
    COUNT(*) as nb_articles,
    AVG(content_length) as avg_length
FROM analytics.fact_articles
GROUP BY source, country, publication_date;

-- Message de confirmation
DO $$
BEGIN
    RAISE NOTICE 'Data Warehouse initialise avec succes !';
END $$;
