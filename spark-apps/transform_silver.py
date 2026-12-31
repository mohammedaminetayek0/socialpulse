"""SOC-14 — Job PySpark de transformation Bronze -> Silver (Apache Iceberg v2 + Parquet MinIO).

Lit les 6 tables Bronze ``socialpulse.bronze.*``, applique nettoyage, normalisation UTF-8 NFC,
conversion stricte UTC, gestion des nulls, déduplication UUID et extraction des hashtags, puis
écrit de façon idempotente les 7 tables Silver ``socialpulse.silver.*`` (catalogue JDBC PostgreSQL)
et un miroir Parquet dans ``s3a://silver/``.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from typing import Dict, List

from pyspark.sql import DataFrame, SparkSession

from common import CATALOG_NAME, build_spark_session
from silver_transforms import (
    clean_comments,
    clean_hashtags,
    clean_posts,
    clean_reactions,
    clean_shares,
    clean_users,
)

SILVER_PARQUET_BUCKET = "s3a://silver"


def build_silver_spark_session(master: str) -> SparkSession:
    """Crée la SparkSession (mode cluster Standalone sans recopie RPC des JARs, ou local[*])."""
    if master.startswith("spark://"):
        minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio-s3:9000")
        minio_user = os.getenv("MINIO_ROOT_USER", "socialpulse")
        minio_password = os.getenv("MINIO_ROOT_PASSWORD", "socialpulse_minio_dev")
        pg_host = os.getenv("POSTGRES_HOST", "postgres-dw")
        pg_port = os.getenv("POSTGRES_PORT", "5432")
        pg_db = os.getenv("POSTGRES_DB", "socialpulse_dw")
        pg_user = os.getenv("POSTGRES_USER", "socialpulse")
        pg_password = os.getenv("POSTGRES_PASSWORD", "socialpulse_dw_dev")
        jdbc_uri = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}?currentSchema=iceberg_catalog"

        spark = (
            SparkSession.builder.appName("SocialPulse-SOC14-Silver-Transform")
            .master(master)
            .config("spark.executor.cores", "2")
            .config("spark.executor.memory", "1g")
            .config("spark.driver.memory", "1g")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.type", "jdbc")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.uri", jdbc_uri)
            .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.user", pg_user)
            .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.password", pg_password)
            .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", "s3a://iceberg-warehouse")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.schema-version", "V1")
            .config("spark.sql.defaultCatalog", CATALOG_NAME)
            .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", minio_user)
            .config("spark.hadoop.fs.s3a.secret.key", minio_password)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "6")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        return spark
    return build_spark_session("SocialPulse-SOC14-Silver-Transform", master=master)


def _write_iceberg_and_parquet(
    df: DataFrame,
    table_name: str,
    partition_cols: List[str],
    write_parquet: bool,
) -> Dict[str, object]:
    full_table = f"{CATALOG_NAME}.silver.{table_name}"
    writer = (
        df.writeTo(full_table)
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
    )
    if partition_cols:
        writer = writer.partitionedBy(*partition_cols)
    writer.createOrReplace()

    parquet_path = f"{SILVER_PARQUET_BUCKET}/{table_name}" if write_parquet else None
    if write_parquet:
        pw = df.write.mode("overwrite")
        if partition_cols:
            pw = pw.partitionBy(*partition_cols)
        pw.parquet(parquet_path)

    return {
        "iceberg_table": full_table,
        "parquet_path": parquet_path,
        "partition_by": partition_cols,
    }


def _write_quarantine_if_any(rejected_df: DataFrame, entity: str, rejected_count: int) -> str | None:
    if rejected_count <= 0:
        return None
    q_path = f"{SILVER_PARQUET_BUCKET}/_quarantine/{entity}"
    rejected_df.write.mode("overwrite").parquet(q_path)
    return q_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Transformation Bronze -> Silver (SOC-14)")
    parser.add_argument("--master", default="spark://spark-master:7077")
    parser.add_argument("--no-parquet", action="store_true", help="Ne pas écrire le miroir Parquet dans s3a://silver/")
    args = parser.parse_args()

    write_parquet = not args.no_parquet
    t_global = time.perf_counter()
    spark = build_silver_spark_session(args.master)
    report: Dict[str, object] = {
        "task": "SOC-14",
        "executed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "spark_version": spark.version,
        "spark_master": spark.sparkContext.master,
        "catalog": CATALOG_NAME,
        "namespace": "silver",
        "tables": {},
    }

    cached: List[DataFrame] = []
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG_NAME}.silver")

        # 1. Hashtags (référentiel nécessaire à post_hashtags)
        t0 = time.perf_counter()
        ht_df, ht_rej, ht_stats = clean_hashtags(spark.table(f"{CATALOG_NAME}.bronze.hashtags"))
        ht_df = ht_df.cache()
        cached.append(ht_df)
        ht_meta = _write_iceberg_and_parquet(ht_df, "hashtags", [], write_parquet)
        q_path = _write_quarantine_if_any(ht_rej, "hashtags", ht_stats["rejected_rows"])
        report["tables"]["hashtags"] = {
            **ht_stats,
            **ht_meta,
            "quarantine_path": q_path,
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
        }

        # 2. Users
        t0 = time.perf_counter()
        u_df, u_rej, u_stats = clean_users(spark.table(f"{CATALOG_NAME}.bronze.users"))
        u_meta = _write_iceberg_and_parquet(u_df, "users", ["platform"], write_parquet)
        q_path = _write_quarantine_if_any(u_rej, "users", u_stats["rejected_rows"])
        report["tables"]["users"] = {
            **u_stats,
            **u_meta,
            "quarantine_path": q_path,
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
        }

        # 3. Posts + 4. Extraction post_hashtags
        t0 = time.perf_counter()
        p_df, ph_df, p_rej, p_stats = clean_posts(spark.table(f"{CATALOG_NAME}.bronze.posts"), ht_df)
        p_meta = _write_iceberg_and_parquet(p_df, "posts", ["event_date", "platform"], write_parquet)
        q_path = _write_quarantine_if_any(p_rej, "posts", p_stats["rejected_rows"])
        report["tables"]["posts"] = {
            **p_stats,
            **p_meta,
            "quarantine_path": q_path,
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
        }

        t0 = time.perf_counter()
        ph_meta = _write_iceberg_and_parquet(ph_df, "post_hashtags", ["event_date", "platform"], write_parquet)
        report["tables"]["post_hashtags"] = {
            "silver_rows": p_stats["extracted_post_hashtags_rows"],
            **ph_meta,
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
        }

        # 5. Comments
        t0 = time.perf_counter()
        c_df, c_rej, c_stats = clean_comments(spark.table(f"{CATALOG_NAME}.bronze.comments"))
        c_meta = _write_iceberg_and_parquet(c_df, "comments", ["event_date", "platform"], write_parquet)
        q_path = _write_quarantine_if_any(c_rej, "comments", c_stats["rejected_rows"])
        report["tables"]["comments"] = {
            **c_stats,
            **c_meta,
            "quarantine_path": q_path,
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
        }

        # 6. Reactions
        t0 = time.perf_counter()
        r_df, r_rej, r_stats = clean_reactions(spark.table(f"{CATALOG_NAME}.bronze.reactions"))
        r_meta = _write_iceberg_and_parquet(r_df, "reactions", ["event_date", "platform"], write_parquet)
        q_path = _write_quarantine_if_any(r_rej, "reactions", r_stats["rejected_rows"])
        report["tables"]["reactions"] = {
            **r_stats,
            **r_meta,
            "quarantine_path": q_path,
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
        }

        # 7. Shares
        t0 = time.perf_counter()
        s_df, s_rej, s_stats = clean_shares(spark.table(f"{CATALOG_NAME}.bronze.shares"))
        s_meta = _write_iceberg_and_parquet(s_df, "shares", ["event_date", "platform"], write_parquet)
        q_path = _write_quarantine_if_any(s_rej, "shares", s_stats["rejected_rows"])
        report["tables"]["shares"] = {
            **s_stats,
            **s_meta,
            "quarantine_path": q_path,
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
        }

        core_entities = ["hashtags", "users", "posts", "comments", "reactions", "shares"]
        report["totals"] = {
            "bronze_rows": sum(report["tables"][e]["bronze_rows"] for e in core_entities),
            "rejected_rows": sum(report["tables"][e]["rejected_rows"] for e in core_entities),
            "duplicates_removed": sum(report["tables"][e]["duplicates_removed"] for e in core_entities),
            "silver_core_rows": sum(report["tables"][e]["silver_rows"] for e in core_entities),
            "post_hashtags_rows": report["tables"]["post_hashtags"]["silver_rows"],
            "silver_all_tables_rows": sum(report["tables"][e]["silver_rows"] for e in core_entities)
            + report["tables"]["post_hashtags"]["silver_rows"],
        }
        report["total_elapsed_seconds"] = round(time.perf_counter() - t_global, 3)
        report["status"] = "PASS"
    finally:
        for df in cached:
            try:
                df.unpersist()
            except Exception:
                pass
        spark.stop()

    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
