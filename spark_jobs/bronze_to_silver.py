"""
Bronze -> Silver
- Lit tous les JSONL bronze (batch + streaming)
- Supprime les balises HTML résiduelles
- Détecte la langue (langdetect en UDF)
- Normalise le texte (lowercase, espaces, ponctuation)
- Déduplique par article_id (garde le plus récent)
- Filtre les articles invalides (titre vide, contenu < 50 char) → quarantaine
- Écrit en parquet partitionné par source + dt
"""
import os
import re
from pyspark.sql import SparkSession, functions as F, types as T

S3_ENDPOINT  = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
S3_ACCESS    = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
S3_SECRET    = os.environ.get("MINIO_SECRET_KEY", "minioadmin123")

BRONZE = "s3a://bronze/"
SILVER = "s3a://silver/articles/"
QUARANTINE = "s3a://quarantine/silver-rejects/"


def make_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("bronze_to_silver")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .getOrCreate()
    )


# --- UDFs ---
HTML_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")

@F.udf(T.StringType())
def strip_html(s):
    if s is None: return None
    return WS_RE.sub(" ", HTML_RE.sub(" ", s)).strip()


@F.udf(T.StringType())
def detect_lang(text):
    if not text or len(text) < 20:
        return None
    try:
        from langdetect import detect, DetectorFactory
        DetectorFactory.seed = 42
        return detect(text)
    except Exception:
        return None


def main():
    spark = make_spark()
    spark.sparkContext.setLogLevel("WARN")

    # Lecture récursive de tous les jsonl bronze (batch + streaming)
    df = (spark.read
          .option("recursiveFileLookup", "true")
          .json(BRONZE))

    if df.rdd.isEmpty():
        print("Bronze vide, rien à faire.")
        return

    cleaned = (df
        .withColumn("title", strip_html(F.col("title")))
        .withColumn("content", strip_html(F.col("content")))
        .withColumn("author", F.trim(F.col("author")))
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("language", detect_lang(F.col("content")))
        .withColumn("content_length", F.length(F.col("content")))
        .withColumn("published_at_ts", F.to_timestamp("published_at"))
        .withColumn("scraped_at_ts", F.to_timestamp("scraped_at"))
        .withColumn("dt", F.to_date(F.coalesce("published_at_ts", "scraped_at_ts")))
        .drop("raw_html")  # raw_html reste en bronze, pas en silver
    )

    # Règles qualité dures
    valid = cleaned.filter(
        F.col("title").isNotNull() & (F.length("title") > 5) &
        F.col("content").isNotNull() & (F.col("content_length") >= 50) &
        F.col("url").isNotNull()
    )
    rejected = cleaned.subtract(valid).withColumn("reject_reason",
        F.when(F.col("title").isNull() | (F.length("title") <= 5), "title_invalid")
         .when(F.col("content").isNull() | (F.col("content_length") < 50), "content_too_short")
         .when(F.col("url").isNull(), "missing_url")
         .otherwise("unknown"))

    # Déduplication : pour chaque article_id on garde le scraped_at le plus récent
    from pyspark.sql.window import Window
    w = Window.partitionBy("article_id").orderBy(F.desc("scraped_at_ts"))
    deduped = (valid
        .withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .drop("rn"))

    # Écriture
    (deduped.write.mode("overwrite")
        .partitionBy("source", "dt")
        .parquet(SILVER))

    if rejected.count() > 0:
        (rejected.write.mode("append").parquet(QUARANTINE))

    print(f"Silver : {deduped.count()} articles, Quarantine : {rejected.count()}")
    spark.stop()


if __name__ == "__main__":
    main()
