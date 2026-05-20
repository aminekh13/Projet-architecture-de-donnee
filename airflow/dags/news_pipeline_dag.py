"""
DAG principal : pipeline complet exécuté chaque heure
  1. batch_scrape   - lance les scrapers en mode batch (écrit Bronze)
  2. bronze_to_silver - job Spark de nettoyage
  3. silver_to_gold   - job Spark d'agrégation + chargement DWH
  4. data_quality     - Great Expectations sur Silver
  5. publish_metrics  - notification simple en logs

Si une étape échoue, les suivantes sont skip mais le DAG repart au cycle suivant.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Permet d'importer les modules des scrapers et du dossier quality
sys.path.insert(0, "/opt/scrapers")
sys.path.insert(0, "/opt/quality")

default_args = {
    "owner": "iadata",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="news_pipeline_hourly",
    default_args=default_args,
    description="Pipeline complet news : scrape -> bronze -> silver -> gold -> qualité",
    schedule="0 * * * *",      # toutes les heures
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["news", "medallion", "etl"],
) as dag:

    def _run_batch_scraping(**_):
        """Exécute les scrapers en mode batch."""
        import os
        os.environ["MODE"] = "batch"
        # main.py détecte MODE=batch et exécute run_batch()
        import importlib.util
        spec = importlib.util.spec_from_file_location("scraper_main", "/opt/scrapers/main.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        mod.run_batch()

    batch_scrape = PythonOperator(
        task_id="batch_scrape",
        python_callable=_run_batch_scraping,
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=(
            "spark-submit "
            "--packages org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
            "org.postgresql:postgresql:42.7.3 "
            "--master spark://spark:7077 "
            "/opt/spark_jobs/bronze_to_silver.py"
        ),
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=(
            "spark-submit "
            "--packages org.apache.hadoop:hadoop-aws:3.3.4,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
            "org.postgresql:postgresql:42.7.3 "
            "--master spark://spark:7077 "
            "/opt/spark_jobs/silver_to_gold.py"
        ),
    )

    def _run_quality(**_):
        from run_checks import run_all
        run_all()

    data_quality = PythonOperator(
        task_id="data_quality",
        python_callable=_run_quality,
    )

    def _publish_metrics(**_):
        import psycopg2, os
        dsn = os.environ.get("POSTGRES_DSN", "postgresql://news:news123@postgres:5432/newsdwh")
        with psycopg2.connect(dsn) as c, c.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM gold_dim_articles")
            n = cur.fetchone()[0]
        print(f"[METRIC] Articles totaux en Gold : {n}")

    publish_metrics = PythonOperator(
        task_id="publish_metrics",
        python_callable=_publish_metrics,
    )

    batch_scrape >> bronze_to_silver >> silver_to_gold >> data_quality >> publish_metrics
