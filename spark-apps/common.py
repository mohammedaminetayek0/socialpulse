"""Configuration Spark partagée : Apache Iceberg (catalogue JDBC PostgreSQL) + MinIO S3A."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

CATALOG_NAME = "socialpulse"
ICEBERG_WAREHOUSE = "s3a://iceberg-warehouse"
BRONZE_PARQUET_BUCKET = "s3a://bronze"


def _extra_jars_csv() -> str:
    jars_dir = Path("/opt/spark/extra-jars")
    if not jars_dir.exists():
        return ""
    jars = sorted(str(p) for p in jars_dir.glob("*.jar"))
    return ",".join(jars)


def build_spark_session(app_name: str, master: str | None = None) -> SparkSession:
    """Crée une SparkSession configurée pour Iceberg JDBC (PostgreSQL) et MinIO (S3A)."""
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio-s3:9000")
    minio_user = os.getenv("MINIO_ROOT_USER", "socialpulse")
    minio_password = os.getenv("MINIO_ROOT_PASSWORD", "socialpulse_minio_dev")

    pg_host = os.getenv("POSTGRES_HOST", "postgres-dw")
    pg_port = os.getenv("POSTGRES_PORT", "5432")
    pg_db = os.getenv("POSTGRES_DB", "socialpulse_dw")
    pg_user = os.getenv("POSTGRES_USER", "socialpulse")
    pg_password = os.getenv("POSTGRES_PASSWORD", "socialpulse_dw_dev")

    jdbc_uri = f"jdbc:postgresql://{pg_host}:{pg_port}/{pg_db}?currentSchema=iceberg_catalog"

    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)

    jars_csv = _extra_jars_csv()
    if jars_csv:
        builder = builder.config("spark.jars", jars_csv)

    spark = (
        builder
        # --- Extensions & catalogue JDBC Apache Iceberg ---
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.type", "jdbc")
        .config(f"spark.sql.catalog.{CATALOG_NAME}.uri", jdbc_uri)
        .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.user", pg_user)
        .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.password", pg_password)
        .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", ICEBERG_WAREHOUSE)
        .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.schema-version", "V1")
        .config("spark.sql.defaultCatalog", CATALOG_NAME)
        # --- MinIO (S3A compatible) ---
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_password)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # --- Optimisations locales (mitigation RAM R2) ---
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
