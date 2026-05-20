FROM apache/airflow:2.10.2-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
      default-jre-headless curl && \
    rm -rf /var/lib/apt/lists/*
USER airflow

# Dépendances pour les DAGs (réutilisent les scrapers + checks qualité)
RUN pip install --no-cache-dir \
      requests==2.32.3 \
      beautifulsoup4==4.12.3 \
      lxml==5.3.0 \
      feedparser==6.0.11 \
      minio==7.2.7 \
      kafka-python==2.0.2 \
      langdetect==1.0.9 \
      pyspark==3.5.0 \
      great-expectations==1.1.3 \
      psycopg2-binary==2.9.9 \
      pandas==2.2.2 \
      tenacity==9.0.0
