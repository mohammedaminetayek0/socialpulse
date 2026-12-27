"""Ingestion couche Bronze : Apache Kafka (5 topics) -> MinIO / Apache Iceberg (SOC-11).

- Consomme les 5 topics officiels Kafka en mode batch déterministe (earliest -> latest) :
    social.users, social.posts, social.comments, social.reactions, social.shares
- Préserve la charge utile JSON brute (`raw_json`) + métadonnées Kafka (auditabilité).
- Écrit dans :
    1) de vraies tables Apache Iceberg ACID (`socialpulse.bronze.<entity>`)
       partitionnées par `(ingestion_date, platform)` dans `s3a://iceberg-warehouse/` ;
    2) des fichiers Parquet bruts partitionnés dans `s3a://bronze/<entity>/`.
- Ingère également le référentiel `hashtags.jsonl` (pas de topic Kafka selon SOC-4).
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from common import BRONZE_PARQUET_BUCKET, CATALOG_NAME, build_spark_session

KAFKA_TOPICS: dict[str, str] = {
    "users": "social.users",
    "posts": "social.posts",
    "comments": "social.comments",
    "reactions": "social.reactions",
    "shares": "social.shares",
}


def ingest_kafka_entity(
    spark,
    entity: str,
    topic: str,
    bootstrap_servers: str,
    ingestion_date: str,
    write_parquet_copy: bool = True,
) -> dict:
    t0 = time.perf_counter()
    raw_df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    bronze_df = (
        raw_df.select(
            F.col("value").cast("string").alias("raw_json"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.coalesce(
                F.get_json_object(F.col("value").cast("string"), "$.platform"),
                F.lit("unknown"),
            ).alias("platform"),
            F.lit(ingestion_date).alias("ingestion_date"),
        )
        .cache()
    )

    row_count = bronze_df.count()
    table_name = f"{CATALOG_NAME}.bronze.{entity}"

    # Création/remplacement idempotent de la table Apache Iceberg partitionnée
    if spark.catalog.tableExists(table_name):
        spark.sql(f"DROP TABLE {table_name}")

    (
        bronze_df.writeTo(table_name)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy("ingestion_date", "platform")
        .create()
    )

    if write_parquet_copy and row_count > 0:
        parquet_path = f"{BRONZE_PARQUET_BUCKET}/{entity}"
        (
            bronze_df.write.mode("overwrite")
            .partitionBy("ingestion_date", "platform")
            .parquet(parquet_path)
        )

    bronze_df.unpersist()
    elapsed = round(time.perf_counter() - t0, 3)
    return {
        "entity": entity,
        "source": f"kafka:{topic}",
        "iceberg_table": table_name,
        "parquet_path": f"{BRONZE_PARQUET_BUCKET}/{entity}" if write_parquet_copy else None,
        "rows": row_count,
        "elapsed_seconds": elapsed,
    }


def ingest_hashtags_reference(
    spark,
    hashtags_path: str,
    ingestion_date: str,
    write_parquet_copy: bool = True,
) -> dict:
    """Ingère hashtags.jsonl (référentiel sans topic Kafka selon SOC-4)."""
    t0 = time.perf_counter()
    raw_lines = spark.read.text(hashtags_path).filter(F.length(F.trim(F.col("value"))) > 0)
    bronze_df = raw_lines.select(
        F.col("value").alias("raw_json"),
        F.coalesce(F.get_json_object(F.col("value"), "$.hashtag_id"), F.lit("")).alias("hashtag_id"),
        F.coalesce(F.get_json_object(F.col("value"), "$.tag_name"), F.lit("unknown")).alias("tag_name"),
        F.lit("reference:hashtags.jsonl").alias("source"),
        F.lit(ingestion_date).alias("ingestion_date"),
    ).cache()

    row_count = bronze_df.count()
    table_name = f"{CATALOG_NAME}.bronze.hashtags"

    if spark.catalog.tableExists(table_name):
        spark.sql(f"DROP TABLE {table_name}")

    (
        bronze_df.writeTo(table_name)
        .using("iceberg")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy("ingestion_date")
        .create()
    )

    if write_parquet_copy and row_count > 0:
        (
            bronze_df.write.mode("overwrite")
            .partitionBy("ingestion_date")
            .parquet(f"{BRONZE_PARQUET_BUCKET}/hashtags")
        )

    bronze_df.unpersist()
    return {
        "entity": "hashtags",
        "source": hashtags_path,
        "iceberg_table": table_name,
        "parquet_path": f"{BRONZE_PARQUET_BUCKET}/hashtags" if write_parquet_copy else None,
        "rows": row_count,
        "elapsed_seconds": round(time.perf_counter() - t0, 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestion Bronze Kafka -> MinIO / Iceberg (SOC-11)")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-broker:29092"),
    )
    parser.add_argument(
        "--hashtags-path",
        default="/opt/data/generated/dev/hashtags.jsonl",
    )
    parser.add_argument(
        "--ingestion-date",
        default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
    )
    parser.add_argument("--no-parquet-copy", action="store_true")
    parser.add_argument("--master", default="local[*]")
    args = parser.parse_args()

    spark = build_spark_session("SocialPulse-SOC11-Bronze-Kafka", master=args.master)
    t_all = time.perf_counter()
    results = []
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG_NAME}.bronze")

        for entity, topic in KAFKA_TOPICS.items():
            res = ingest_kafka_entity(
                spark=spark,
                entity=entity,
                topic=topic,
                bootstrap_servers=args.bootstrap_servers,
                ingestion_date=args.ingestion_date,
                write_parquet_copy=not args.no_parquet_copy,
            )
            results.append(res)

        if Path(args.hashtags_path).exists():
            results.append(
                ingest_hashtags_reference(
                    spark=spark,
                    hashtags_path=args.hashtags_path,
                    ingestion_date=args.ingestion_date,
                    write_parquet_copy=not args.no_parquet_copy,
                )
            )
    finally:
        spark.stop()

    summary = {
        "task": "SOC-11",
        "mode": "kafka_to_iceberg_bronze",
        "ingestion_date": args.ingestion_date,
        "total_rows": sum(r["rows"] for r in results),
        "total_elapsed_seconds": round(time.perf_counter() - t_all, 3),
        "tables": results,
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
