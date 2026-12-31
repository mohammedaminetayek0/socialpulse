"""SOC-14 — Vérification qualité des 7 tables Silver Apache Iceberg v2 + miroir Parquet."""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import CATALOG_NAME
from transform_silver import SILVER_PARQUET_BUCKET, build_silver_spark_session

CORE_PKS = {
    "hashtags": "hashtag_id",
    "users": "user_id",
    "posts": "post_id",
    "comments": "comment_id",
    "reactions": "reaction_id",
    "shares": "share_id",
}
ALL_TABLES = ["hashtags", "users", "posts", "post_hashtags", "comments", "reactions", "shares"]


def _check_fk(child_df: DataFrame, child_col: str, parent_df: DataFrame, parent_col: str) -> int:
    return (
        child_df.select(child_col)
        .distinct()
        .join(parent_df.select(F.col(parent_col).alias(child_col)).distinct(), on=child_col, how="left_anti")
        .count()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Vérification couche Silver (SOC-14)")
    parser.add_argument("--master", default="spark://spark-master:7077")
    args = parser.parse_args()

    t0 = time.perf_counter()
    spark = build_silver_spark_session(args.master)
    dfs: Dict[str, DataFrame] = {}
    report: Dict[str, object] = {
        "task": "SOC-14",
        "catalog": CATALOG_NAME,
        "namespace": "silver",
        "tables": {},
    }
    ok = True
    try:
        for name in ALL_TABLES:
            full = f"{CATALOG_NAME}.silver.{name}"
            df = spark.table(full).cache()
            dfs[name] = df
            cnt = df.count()
            pq_cnt = spark.read.parquet(f"{SILVER_PARQUET_BUCKET}/{name}").count()
            snaps = spark.sql(f"SELECT snapshot_id, operation FROM {full}.snapshots").collect()
            entry: Dict[str, object] = {
                "iceberg_rows": cnt,
                "parquet_rows": pq_cnt,
                "parquet_match": cnt == pq_cnt,
                "snapshots": len(snaps),
                "last_operation": snaps[-1]["operation"] if snaps else None,
            }
            if name in CORE_PKS:
                pk = CORE_PKS[name]
                nulls = df.filter(F.col(pk).isNull()).count()
                dups = cnt - df.select(pk).distinct().count()
                entry["null_pk"] = nulls
                entry["duplicate_pk"] = dups
                ok = ok and (nulls == 0) and (dups == 0)
            ok = ok and (cnt == pq_cnt)
            report["tables"][name] = entry

        # Contrôle spécifique post_hashtags : unicité (post_id, tag_name) et format propre
        ph = dfs["post_hashtags"]
        ph_dups = ph.count() - ph.select("post_id", "tag_name").distinct().count()
        bad_tags = ph.filter(~F.col("tag_name").rlike(r"^[^#\sA-Z]+$")).count()
        uncategorized_tags = ph.filter(F.col("hashtag_id").isNull()).count()

        # Contrôles d'intégrité référentielle Silver
        fk_checks = {
            "posts_to_users_orphans": _check_fk(dfs["posts"], "user_id", dfs["users"], "user_id"),
            "post_hashtags_to_posts_orphans": _check_fk(ph, "post_id", dfs["posts"], "post_id"),
            "post_hashtags_to_hashtags_orphans": _check_fk(
                ph.filter(F.col("hashtag_id").isNotNull()), "hashtag_id", dfs["hashtags"], "hashtag_id"
            ),
            "comments_to_posts_orphans": _check_fk(dfs["comments"], "post_id", dfs["posts"], "post_id"),
            "comments_to_users_orphans": _check_fk(dfs["comments"], "user_id", dfs["users"], "user_id"),
            "reactions_to_posts_orphans": _check_fk(dfs["reactions"], "post_id", dfs["posts"], "post_id"),
            "reactions_to_users_orphans": _check_fk(dfs["reactions"], "user_id", dfs["users"], "user_id"),
            "shares_to_posts_orphans": _check_fk(dfs["shares"], "post_id", dfs["posts"], "post_id"),
            "shares_to_users_orphans": _check_fk(dfs["shares"], "user_id", dfs["users"], "user_id"),
            "comments_reply_to_id_orphans": _check_fk(
                dfs["comments"].filter(F.col("reply_to_id").isNotNull()),
                "reply_to_id",
                dfs["comments"],
                "comment_id",
            ),
        }

        # Répartition follower_tier (SOC-12 alignement)
        follower_tiers = {
            r["follower_tier"]: int(r["count"])
            for r in dfs["users"].groupBy("follower_tier").count().orderBy("follower_tier").collect()
        }
        # Date keys min/max pour alignement dw.dim_date
        dk = dfs["posts"].agg(F.min("date_key").alias("min_dk"), F.max("date_key").alias("max_dk")).collect()[0]

        report["post_hashtags_quality"] = {
            "duplicate_pairs": ph_dups,
            "invalid_tag_format": bad_tags,
            "unmatched_hashtag_id": uncategorized_tags,
        }
        report["foreign_keys"] = fk_checks
        report["dw_alignment_preview"] = {
            "users_follower_tiers": follower_tiers,
            "posts_date_key_range": {"min": int(dk["min_dk"]), "max": int(dk["max_dk"])},
        }
        report["total_rows_all_tables"] = sum(report["tables"][n]["iceberg_rows"] for n in ALL_TABLES)
        report["elapsed_seconds"] = round(time.perf_counter() - t0, 3)

        ok = ok and ph_dups == 0 and bad_tags == 0 and sum(fk_checks.values()) == 0
        report["overall_status"] = "PASS" if ok else "FAIL"
    finally:
        for df in dfs.values():
            try:
                df.unpersist()
            except Exception:
                pass
        spark.stop()

    print(json.dumps(report, indent=2, ensure_ascii=False))
    if report["overall_status"] != "PASS":
        sys.exit(1)


if __name__ == "__main__":
    main()
