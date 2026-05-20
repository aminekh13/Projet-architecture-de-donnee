"""
Contrôles qualité sur Silver (et Gold pour cohérence).
Dimensions couvertes (cf. cahier des charges) :
  - Complétude  : title, content, published_at, url non-null
  - Cohérence   : article_id unique par url ; content_length > 0
  - Validité    : url bien formée http(s) ; date parseable ; langue dans set autorisé

Résultats persistés dans governance.quality_runs (DWH).
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime
from io import BytesIO

import psycopg2
from minio import Minio

PG_DSN = os.environ.get("POSTGRES_DSN", "postgresql://news:news123@postgres:5432/newsdwh")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000").replace("http://", "").replace("https://", "")
MINIO_ACCESS = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.environ.get("MINIO_SECRET_KEY", "minioadmin123")

URL_RE = re.compile(r"^https?://[^\s]+$")
ALLOWED_LANGS = {"fr", "en", "ar", "es", "de", "it", "pt", "ru"}


def log_run(check, layer, dimension, total, failed, success, details):
    with psycopg2.connect(PG_DSN) as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO governance.quality_runs
               (check_name, layer, dimension, rows_checked, rows_failed, success, details)
               VALUES (%s,%s,%s,%s,%s,%s,%s)""",
            (check, layer, dimension, total, failed, success, json.dumps(details)),
        )
    flag = "OK" if success else "FAIL"
    print(f"[{flag}] {check:35s} | {failed}/{total} failed | {details}")


def run_all():
    """
    Lit le DWH (gold_dim_articles = projection Silver) et exécute la batterie de tests.
    On utilise Postgres parce qu'il a déjà tout, pas besoin de retaper Spark ici.
    """
    with psycopg2.connect(PG_DSN) as conn, conn.cursor() as cur:

        # ----- COMPLÉTUDE -----
        cur.execute("SELECT COUNT(*) FROM gold_dim_articles")
        total = cur.fetchone()[0]
        if total == 0:
            print("Pas d'articles à valider.")
            return

        # 1. titre manquant
        cur.execute("SELECT COUNT(*) FROM gold_dim_articles WHERE title IS NULL OR length(title) < 5")
        n = cur.fetchone()[0]
        log_run("article_sans_titre", "silver", "completeness", total, n, n == 0,
                {"threshold": "<5 chars"})

        # 2. date manquante
        cur.execute("SELECT COUNT(*) FROM gold_dim_articles WHERE published_at_ts IS NULL")
        n = cur.fetchone()[0]
        log_run("date_publication_manquante", "silver", "completeness", total, n,
                n / max(total, 1) < 0.30,  # tolérance : certains sites n'exposent pas la date
                {"tolerance_pct": 30})

        # 3. contenu trop court
        cur.execute("SELECT COUNT(*) FROM gold_dim_articles WHERE content_length < 50")
        n = cur.fetchone()[0]
        log_run("contenu_trop_court", "silver", "validity", total, n, n == 0,
                {"min_length": 50})

        # ----- COHÉRENCE -----
        # 4. article_id unique
        cur.execute("""SELECT COUNT(*) FROM (
                        SELECT article_id FROM gold_dim_articles
                        GROUP BY article_id HAVING COUNT(*) > 1
                    ) t""")
        n = cur.fetchone()[0]
        log_run("article_id_unique", "silver", "consistency", total, n, n == 0, {})

        # 5. date scrape >= date publication
        cur.execute("""SELECT COUNT(*) FROM gold_dim_articles
                       WHERE published_at_ts > scraped_at_ts""")
        n = cur.fetchone()[0]
        log_run("ordre_temporel_pub_scrape", "silver", "consistency", total, n, n == 0, {})

        # ----- VALIDITÉ -----
        # 6. URL valide
        cur.execute("SELECT url FROM gold_dim_articles")
        urls = [r[0] for r in cur.fetchall()]
        bad_urls = sum(1 for u in urls if not u or not URL_RE.match(u))
        log_run("url_bien_formee", "silver", "validity", total, bad_urls, bad_urls == 0, {})

        # 7. langue dans l'ensemble autorisé
        cur.execute("SELECT language FROM gold_dim_articles WHERE language IS NOT NULL")
        langs = [r[0] for r in cur.fetchall()]
        bad_lang = sum(1 for l in langs if l not in ALLOWED_LANGS)
        log_run("langue_dans_referentiel", "silver", "validity",
                len(langs), bad_lang, bad_lang == 0, {"allowed": list(ALLOWED_LANGS)})

        # ----- COHÉRENCE GOLD vs SILVER -----
        cur.execute("SELECT COALESCE(SUM(nb_articles),0) FROM gold_articles_par_source")
        s_gold = cur.fetchone()[0]
        coherent = s_gold == total
        log_run("gold_source_total_match", "gold", "consistency", total,
                abs(s_gold - total), coherent,
                {"gold_sum": s_gold, "silver_total": total})


if __name__ == "__main__":
    run_all()
