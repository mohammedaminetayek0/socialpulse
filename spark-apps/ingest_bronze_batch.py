"""Plan B (repli batch SOC-11) : JSONL directs -> MinIO Parquet partitionné (+ option Iceberg).

Permet d'alimenter la couche Bronze sans aucune dépendance Kafka (mitigation risque R3).
Exemple :
  spark-submit /opt/spark-apps/ingest_bronze_batch.py --data-dir /opt/data/generated/dev
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from common import BRONZE_PARQUET_BUCKET, CATALOG_NAME, build_spark_session

ENTITIES = ["hashtags", "users", "posts", "comments", "reactions", "shares"]


def main() -> None:
    parser = argparse.ArgumentParser(description="Plan B repli batch JSONL -> MinIO Bronze Parquet (SOC-11)")
    parser.add_argument("--data-dir", default="/opt/data/generated/dev")
    parser.add_argument("--ingestion-date", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    parser.add_argument("--prefix", default="batch_fallback")
    parser.add_argument("--write-iceberg", action="store_true", help="Écrit aussi dans bronze.<entity>_batch")
    parser.add_argument("--master", default="local[*]")
    args = parser.parse_args()

    spark = build_spark_session("SocialPulse-SOC11-Bronze-BatchFallback", master=args.master)
    t_all = time.perf_counter()
    results = []
    try:
        if args.write_iceberg:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG_NAME}.bronze")

        for entity in ENTITIES:
            fpath = Path(args.data_dir) / f"{entity}.jsonl"
            if not fpath.exists():
                continue

            t0 = time.perf_counter()
            raw_lines = spark.read.text(str(fpath)).filter(F.length(F.trim(F.col("value"))) > 0)
            if entity == "hashtags":
                df = raw_lines.select(
                    F.col("value").alias("raw_json"),
                    F.lit("batch_fallback").alias("source"),
                    F.lit(args.ingestion_date).alias("ingestion_date"),
                ).cache()
                part_cols = ["ingestion_date"]
            else:
                df = raw_lines.select(
                    F.col("value").alias("raw_json"),
                    F.coalesce(F.get_json_object(F.col("value"), "$.platform"), F.lit("unknown")).alias("platform"),
                    F.lit("batch_fallback").alias("source"),
                    F.lit(args.ingestion_date).alias("ingestion_date"),
                ).cache()
                part_cols = ["ingestion_date", "platform"]

            row_count = df.count()
            target_path = f"{BRONZE_PARQUET_BUCKET}/{args.prefix}/{entity}"
            df.write.mode("overwrite").partitionBy(*part_cols).parquet(target_path)

            if args.write_iceberg:
                tbl = f"{CATALOG_NAME}.bronze.{entity}_batch"
                if spark.catalog.tableExists(tbl):
                    spark.sql(f"DROP TABLE {tbl}")
                (
                    df.writeTo(tbl)
                    .using("iceberg")
                    .tableProperty("format-version", "2")
                    .partitionedBy(*part_cols)
                    .create()
                )

            df.unpersist()
            results.append(
                {
                    "entity": entity,
                    "source": str(fpath),
                    "parquet_path": target_path,
                    "rows": row_count,
                    "elapsed_seconds": round(time.perf_counter() - t0, 3),
                }
            )
    finally:
        spark.stop()

    print(
        json.dumps(
            {
                "task": "SOC-11",
                "mode": "batch_fallback_parquet",
                "ingestion_date": args.ingestion_date,
                "total_rows": sum(r["rows"] for r in results),
                "total_elapsed_seconds": round(time.perf_counter() - t_all, 3),
                "outputs": results,
            },
            indent=2,
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
