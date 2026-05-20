"""
Silver -> Gold (tables analytiques agrégées)
Produit 5 tables :
  - articles_par_jour
  - articles_par_source
  - articles_par_categorie
  - articles_par_langue
  - top_mots_cles (TF simple sur le contenu, top 200/jour)
Écrit en parquet ET charge dans Postgres (DWH).
"""
import os
import re

from pyspark.sql import SparkSession, functions as F, types as T

S3_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
S3_ACCESS = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
S3_SECRET = os.environ.get("MINIO_SECRET_KEY", "minioadmin123")
PG_DSN = os.environ.get("POSTGRES_DSN", "postgresql://news:news123@postgres:5432/newsdwh")
# Parsing propre du DSN
from urllib.parse import urlparse
_u = urlparse(PG_DSN)
PG_URL = f"jdbc:postgresql://{_u.hostname}:{_u.port or 5432}{_u.path}"
PG_USER = _u.username
PG_PWD = _u.password

SILVER = "s3a://silver/articles/"
GOLD = "s3a://gold/"

STOPWORDS = {
    # FR
    "le","la","les","de","des","du","un","une","et","ou","à","au","aux","en",
    "que","qui","quoi","dont","ce","ces","cette","ses","son","sa","leur","leurs",
    "pour","par","pas","plus","sur","sous","avec","sans","mais","donc","or","ni","car",
    "est","sont","était","être","avoir","fait","dit","aussi","tout","tous","toute","toutes",
    # EN
    "the","a","an","of","in","on","at","to","for","and","or","but","is","are","was","were",
    "be","been","being","this","that","these","those","it","its","with","from","by","as",
    "has","have","had","not","no","do","does","did","will","would","can","could","should",
    # AR (transliterated common)
    "في","من","على","إلى","عن","مع","هذا","هذه","ذلك","التي","الذي","هو","هي",
}


def make_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("silver_to_gold")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.jars.packages",
                "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.postgresql:postgresql:42.7.3")
        .getOrCreate()
    )


def write_pg(df, table):
    (df.write
        .format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", table)
        .option("user", PG_USER)
        .option("password", PG_PWD)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save())
    print(f"-> postgres.{table}")


@F.udf(T.ArrayType(T.StringType()))
def tokenize(text):
    if not text: return []
    words = re.findall(r"[\w\u0600-\u06FF]+", text.lower())
    return [w for w in words if len(w) > 2 and w not in STOPWORDS]


def main():
    spark = make_spark()
    spark.sparkContext.setLogLevel("WARN")

    silver = spark.read.parquet(SILVER)
    if silver.rdd.isEmpty():
        print("Silver vide.")
        return

    # 1) articles par jour
    par_jour = (silver.groupBy("dt").count()
                .withColumnRenamed("count", "nb_articles")
                .orderBy("dt"))
    par_jour.write.mode("overwrite").parquet(GOLD + "articles_par_jour/")
    write_pg(par_jour, "gold_articles_par_jour")

    # 2) articles par source
    par_source = (silver.groupBy("source", "dt").count()
                  .withColumnRenamed("count", "nb_articles"))
    par_source.write.mode("overwrite").parquet(GOLD + "articles_par_source/")
    write_pg(par_source, "gold_articles_par_source")

    # 3) articles par catégorie
    par_cat = (silver.filter(F.col("category").isNotNull())
               .groupBy("category", "source").count()
               .withColumnRenamed("count", "nb_articles")
               .orderBy(F.desc("nb_articles")))
    par_cat.write.mode("overwrite").parquet(GOLD + "articles_par_categorie/")
    write_pg(par_cat, "gold_articles_par_categorie")

    # 4) articles par langue
    par_lang = (silver.filter(F.col("language").isNotNull())
                .groupBy("language", "dt").count()
                .withColumnRenamed("count", "nb_articles"))
    par_lang.write.mode("overwrite").parquet(GOLD + "articles_par_langue/")
    write_pg(par_lang, "gold_articles_par_langue")

    # 5) top mots-clés par jour
    tokens = (silver
        .withColumn("tokens", tokenize(F.col("content")))
        .select("dt", F.explode("tokens").alias("mot")))
    top_mots = (tokens.groupBy("dt", "mot").count()
                .withColumnRenamed("count", "frequence"))
    # garder top 200 par jour
    from pyspark.sql.window import Window
    w = Window.partitionBy("dt").orderBy(F.desc("frequence"))
    top_mots = (top_mots.withColumn("rang", F.row_number().over(w))
                .filter("rang <= 200"))
    top_mots.write.mode("overwrite").parquet(GOLD + "top_mots_cles/")
    write_pg(top_mots, "gold_top_mots_cles")

    # 6) Table dimensionnelle : dim_article (utile pour dashboard d'exploration)
    dim_articles = silver.select(
        "article_id","title","source","category","language",
        "author","published_at_ts","scraped_at_ts","url","dt","content_length")
    dim_articles.write.mode("overwrite").parquet(GOLD + "dim_articles/")
    write_pg(dim_articles, "gold_dim_articles")

    print("Gold layer prêt.")
    spark.stop()


if __name__ == "__main__":
    main()
