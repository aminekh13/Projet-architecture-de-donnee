"""
Point d'entrée des scrapers.
- MODE=batch    : scrape tout, écrit en JSONL local + uploade en bronze MinIO, puis exit
- MODE=streaming: tourne en boucle, chaque nouvel article -> Kafka topic news.articles.raw
"""
from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timezone
from io import BytesIO

from kafka import KafkaProducer
from minio import Minio

from base_scraper import Article
from hespress_scraper import HespressScraper
from bbc_scraper import BBCScraper
from aljazeera_scraper import AlJazeeraScraper

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s :: %(message)s",
)
log = logging.getLogger("scraper-main")

MODE = os.environ.get("MODE", "streaming").lower()
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "news.articles.raw")
SCRAPE_INTERVAL = int(os.environ.get("SCRAPE_INTERVAL_SEC", "3600"))  # 1h en streaming

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000").replace("http://", "").replace("https://", "")
MINIO_ACCESS = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.environ.get("MINIO_SECRET_KEY", "minioadmin123")
BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET", "bronze")

SCRAPERS = [HespressScraper(), BBCScraper(), AlJazeeraScraper()]


def kafka_producer() -> KafkaProducer:
    for attempt in range(10):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=5,
                linger_ms=200,
            )
        except Exception as e:
            log.warning("Kafka indispo (%s), retry %d/10", e, attempt + 1)
            time.sleep(5)
    raise RuntimeError("Kafka introuvable")


def minio_client() -> Minio:
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS,
        secret_key=MINIO_SECRET,
        secure=False,
    )


def upload_bronze(client: Minio, articles: list[Article], source: str) -> str:
    """Écrit un batch JSONL dans bronze/<source>/dt=YYYY-MM-DD/HHMMSS.jsonl"""
    now = datetime.now(timezone.utc)
    key = f"{source}/dt={now:%Y-%m-%d}/{now:%H%M%S}.jsonl"
    payload = "\n".join(json.dumps(a.to_dict(), ensure_ascii=False) for a in articles).encode("utf-8")
    client.put_object(
        BRONZE_BUCKET, key, BytesIO(payload), length=len(payload),
        content_type="application/json",
    )
    return key


def run_batch():
    log.info("=== MODE BATCH ===")
    mc = minio_client()
    for scraper in SCRAPERS:
        articles = list(scraper.run(limit=30))
        if not articles:
            log.warning("[%s] aucun article", scraper.source_name)
            continue
        key = upload_bronze(mc, articles, scraper.source_name)
        log.info("[%s] %d articles -> s3://%s/%s",
                 scraper.source_name, len(articles), BRONZE_BUCKET, key)


def run_streaming():
    log.info("=== MODE STREAMING (interval=%ds) ===", SCRAPE_INTERVAL)
    producer = kafka_producer()
    seen: set[str] = set()  # dédup en mémoire entre cycles

    while True:
        for scraper in SCRAPERS:
            try:
                for art in scraper.run(limit=20):
                    if art.article_id in seen:
                        continue
                    seen.add(art.article_id)
                    # event = article mais SANS le raw_html (trop lourd pour Kafka)
                    event = art.to_dict()
                    event.pop("raw_html", None)
                    producer.send(KAFKA_TOPIC, key=art.article_id, value=event)
                    log.info("→ kafka %s [%s] %s", KAFKA_TOPIC, art.source, art.title[:80])
            except Exception as e:
                log.exception("Erreur scraper %s : %s", scraper.source_name, e)
        producer.flush()

        # cap mémoire dédup pour pas exploser
        if len(seen) > 10000:
            seen = set(list(seen)[-5000:])

        log.info("Cycle terminé, attente %ds...", SCRAPE_INTERVAL)
        time.sleep(SCRAPE_INTERVAL)


if __name__ == "__main__":
    if MODE == "batch":
        run_batch()
    else:
        run_streaming()
