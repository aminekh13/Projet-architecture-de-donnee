"""
Consumer Kafka : lit news.articles.raw et écrit les événements en Bronze MinIO.
Bufferisation par micro-batch (100 événements ou 60 secondes).
Partition : bronze/streaming/<source>/dt=YYYY-MM-DD/HH/<ts>.jsonl
"""
from __future__ import annotations

import json
import logging
import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from io import BytesIO

from kafka import KafkaConsumer
from minio import Minio

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("stream-consumer")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "news.articles.raw")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000").replace("http://", "").replace("https://", "")
MINIO_ACCESS = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.environ.get("MINIO_SECRET_KEY", "minioadmin123")
BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET", "bronze")

BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "100"))
FLUSH_INTERVAL = int(os.environ.get("FLUSH_INTERVAL_SEC", "60"))


def make_consumer() -> KafkaConsumer:
    for i in range(15):
        try:
            return KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="bronze-writer",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
        except Exception as e:
            log.warning("Kafka pas prêt (%s), retry %d/15", e, i+1)
            time.sleep(5)
    raise RuntimeError("Kafka introuvable")


def flush(client: Minio, buffer: dict[str, list[dict]]) -> None:
    now = datetime.now(timezone.utc)
    for source, events in buffer.items():
        if not events:
            continue
        key = f"streaming/{source}/dt={now:%Y-%m-%d}/hour={now:%H}/{now:%H%M%S%f}.jsonl"
        payload = "\n".join(json.dumps(e, ensure_ascii=False) for e in events).encode("utf-8")
        client.put_object(BRONZE_BUCKET, key, BytesIO(payload),
                          length=len(payload), content_type="application/json")
        log.info("flushed %d → s3://%s/%s", len(events), BRONZE_BUCKET, key)
    buffer.clear()


def main():
    log.info("Démarrage consumer topic=%s -> bucket=%s", KAFKA_TOPIC, BRONZE_BUCKET)
    consumer = make_consumer()
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)

    buffer: dict[str, list[dict]] = defaultdict(list)
    last_flush = time.time()
    total = 0

    for msg in consumer:
        event = msg.value
        source = event.get("source", "unknown")
        buffer[source].append(event)
        total += 1

        size = sum(len(v) for v in buffer.values())
        if size >= BATCH_SIZE or (time.time() - last_flush) >= FLUSH_INTERVAL:
            flush(client, buffer)
            last_flush = time.time()
            log.info("Total ingéré depuis le démarrage : %d", total)


if __name__ == "__main__":
    main()
