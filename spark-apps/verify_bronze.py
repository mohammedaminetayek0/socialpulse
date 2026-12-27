"""Vérification de la couche Bronze Apache Iceberg (MinIO + catalogue PostgreSQL JDBC)."""

from __future__ import annotations

import json

from pyspark.sql import functions as F

from common import CATALOG_NAME, build_spark_session

TABLES = ["hashtags", "users", "posts", "comments", "reactions", "shares"]


def main() -> None:
    spark = build_spark_session("SocialPulse-SOC11-Verify-Bronze", master="local[*]")
    report = {"task": "SOC-11", "catalog": CATALOG_NAME, "namespace": "bronze", "tables": {}}
    total = 0
    try:
        for name in TABLES:
            full = f"{CATALOG_NAME}.bronze.{name}"
            df = spark.table(full)
            cnt = df.count()
            total += cnt
            snaps = spark.sql(f"SELECT snapshot_id, operation FROM {full}.snapshots").collect()
            entry = {
                "rows": cnt,
                "columns": df.columns,
                "snapshots": len(snaps),
                "last_operation": snaps[-1]["operation"] if snaps else None,
            }
            if "platform" in df.columns:
                by_plat = {
                    r["platform"]: r["count"]
                    for r in df.groupBy("platform").count().orderBy("platform").collect()
                }
                entry["by_platform"] = by_plat
            dates = [
                r["ingestion_date"]
                for r in df.select("ingestion_date").distinct().orderBy("ingestion_date").collect()
            ]
            entry["ingestion_dates"] = dates
            sample = df.select("raw_json").limit(1).collect()
            entry["sample_raw_json"] = sample[0]["raw_json"] if sample else None
            report["tables"][name] = entry
        report["total_rows_all_tables"] = total
    finally:
        spark.stop()

    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
