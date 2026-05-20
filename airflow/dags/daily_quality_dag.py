"""
DAG quotidien (minuit) : rapport qualité agrégé + métriques de gouvernance.
Sépare le suivi quotidien du pipeline ETL horaire.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import sys, os
sys.path.insert(0, "/opt/quality")

from airflow import DAG
from airflow.operators.python import PythonOperator


def daily_quality_report(**_):
    import psycopg2, json
    dsn = os.environ.get("POSTGRES_DSN", "postgresql://news:news123@postgres:5432/newsdwh")
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT source,
                   COUNT(*)                                  AS total,
                   SUM(CASE WHEN content_length IS NULL OR content_length < 50 THEN 1 ELSE 0 END) AS bad_len,
                   SUM(CASE WHEN published_at_ts IS NULL THEN 1 ELSE 0 END) AS missing_date,
                   SUM(CASE WHEN language IS NULL THEN 1 ELSE 0 END) AS missing_lang
            FROM gold_dim_articles
            WHERE dt >= CURRENT_DATE - INTERVAL '1 day'
            GROUP BY source;
        """)
        rows = cur.fetchall()
        report = [
            {"source": r[0], "total": r[1], "bad_len": r[2],
             "missing_date": r[3], "missing_lang": r[4],
             "completeness_pct": round(100*(1 - (r[2]+r[3])/max(r[1],1)), 2)}
            for r in rows
        ]
    print("[DAILY QUALITY]", json.dumps(report, indent=2, ensure_ascii=False))


with DAG(
    dag_id="news_daily_quality_report",
    description="Rapport qualité quotidien",
    schedule="0 0 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["quality", "governance"],
):
    PythonOperator(task_id="daily_quality_report", python_callable=daily_quality_report)
