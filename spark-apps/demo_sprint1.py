"""SOC-13 — Initiation PySpark & Démo de validation bout en bout (Fin de Sprint 1).

Valide sous PySpark 3.5.3 :
1. Lecture des 6 tables Apache Iceberg v2 (catalogue JDBC PostgreSQL + MinIO S3A)
   et du snapshot courant (time-travel ``VERSION AS OF``).
2. Cohérence des comptages entre Iceberg Bronze, Parquet principal (``s3a://bronze/``)
   et Plan B repli batch (``s3a://bronze/batch_fallback/``).
3. Parsing typé de ``raw_json`` selon les 6 contrats JSON ``SOC-4`` (valeurs nulles,
   doublons de clés primaires, intégrité référentielle FK et fils ``reply_to_id``).
4. Agrégations analytiques préparatoires au Sprint 2 (Silver/Gold) :
   - volumes par plateforme, langue et vérité terrain ``sentiment_truth``
   - Top 10 hashtags (``explode`` + jointure ``bronze.hashtags``)
   - engagement moyen posts normaux vs posts viraux (``is_viral_event``)
   - répartition des types de réactions et des canaux de partage
   - Top 5 pays et Top 5 créateurs par abonnés
5. Optionnel : recoupement avec les 600 posts du jeu de test NLP ``SOC-9``.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from common import BRONZE_PARQUET_BUCKET, CATALOG_NAME, build_spark_session

ENTITIES = ["hashtags", "users", "posts", "comments", "reactions", "shares"]

# Schémas strictement alignés sur contracts/*.schema.json (SOC-4)
HASHTAG_SCHEMA = StructType(
    [
        StructField("hashtag_id", StringType(), False),
        StructField("tag_name", StringType(), False),
        StructField("category_label", StringType(), False),
        StructField("viral_burst_flag", BooleanType(), False),
    ]
)

LOCATION_SCHEMA = StructType(
    [
        StructField("country", StringType(), False),
        StructField("region", StringType(), False),
        StructField("city", StringType(), False),
        StructField("timezone", StringType(), False),
    ]
)

USER_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), False),
        StructField("platform", StringType(), False),
        StructField("username", StringType(), False),
        StructField("location", LOCATION_SCHEMA, False),
        StructField("followers_cnt", IntegerType(), False),
        StructField("account_type", StringType(), False),
        StructField("verified", BooleanType(), False),
        StructField("created_at", StringType(), False),
    ]
)

POST_SCHEMA = StructType(
    [
        StructField("post_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("platform", StringType(), False),
        StructField("content_text", StringType(), False),
        StructField("lang", StringType(), False),
        StructField("timestamp", StringType(), False),
        StructField("is_viral_event", BooleanType(), False),
        StructField("hashtags", ArrayType(StringType(), False), False),
        StructField("sentiment_truth", StringType(), False),
    ]
)

COMMENT_SCHEMA = StructType(
    [
        StructField("comment_id", StringType(), False),
        StructField("post_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("platform", StringType(), False),
        StructField("text", StringType(), False),
        StructField("created_at", StringType(), False),
        StructField("reply_to_id", StringType(), True),
    ]
)

REACTION_SCHEMA = StructType(
    [
        StructField("reaction_id", StringType(), False),
        StructField("post_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("platform", StringType(), False),
        StructField("reaction_type", StringType(), False),
        StructField("created_at", StringType(), False),
    ]
)

SHARE_SCHEMA = StructType(
    [
        StructField("share_id", StringType(), False),
        StructField("post_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("platform", StringType(), False),
        StructField("target_channel", StringType(), False),
        StructField("created_at", StringType(), False),
    ]
)

SCHEMAS = {
    "hashtags": HASHTAG_SCHEMA,
    "users": USER_SCHEMA,
    "posts": POST_SCHEMA,
    "comments": COMMENT_SCHEMA,
    "reactions": REACTION_SCHEMA,
    "shares": SHARE_SCHEMA,
}

PRIMARY_KEYS = {
    "hashtags": "hashtag_id",
    "users": "user_id",
    "posts": "post_id",
    "comments": "comment_id",
    "reactions": "reaction_id",
    "shares": "share_id",
}


def build_demo_spark_session(master: str) -> SparkSession:
    """Construit la session Spark en chargeant les JARs montés sur master & worker."""
    if master.startswith("spark://"):
        # Évite de transférer 315 Mo de JARs par RPC : ils sont déjà montés en ro sur /opt/spark/extra-jars.
        jars_dir = Path("/opt/spark/extra-jars")
        classpath = ":".join(sorted(str(p) for p in jars_dir.glob("*.jar")))
        spark = (
            SparkSession.builder.appName("SocialPulse-SOC13-Demo-Sprint1")
            .master(master)
            .config("spark.driver.extraClassPath", classpath)
            .config("spark.executor.extraClassPath", classpath)
            .config("spark.executor.cores", "2")
            .config("spark.executor.memory", "1g")
            .config("spark.driver.memory", "1g")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.type", "jdbc")
            .config(
                f"spark.sql.catalog.{CATALOG_NAME}.uri",
                "jdbc:postgresql://postgres-dw:5432/socialpulse_dw?currentSchema=iceberg_catalog",
            )
            .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.user", "socialpulse")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.password", "socialpulse_dw_dev")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", "s3a://iceberg-warehouse")
            .config(f"spark.sql.catalog.{CATALOG_NAME}.jdbc.schema-version", "V1")
            .config("spark.sql.defaultCatalog", CATALOG_NAME)
            .config("spark.hadoop.fs.s3a.endpoint", "http://minio-s3:9000")
            .config("spark.hadoop.fs.s3a.access.key", "socialpulse")
            .config("spark.hadoop.fs.s3a.secret.key", "socialpulse_minio_dev")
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
    return build_spark_session("SocialPulse-SOC13-Demo-Sprint1", master=master)


def parse_entity(raw_df: DataFrame, entity: str) -> DataFrame:
    """Parse ``raw_json`` en colonnes typées selon le contrat JSON ``SOC-4``."""
    parsed = raw_df.select(F.from_json(F.col("raw_json"), SCHEMAS[entity]).alias("d"))
    return parsed.select("d.*")


def check_fk(child_df: DataFrame, child_col: str, parent_df: DataFrame, parent_col: str) -> int:
    """Compte les clés étrangères orphelines (left_anti)."""
    return child_df.select(child_col).distinct().join(
        parent_df.select(F.col(parent_col).alias(child_col)).distinct(),
        on=child_col,
        how="left_anti",
    ).count()


def main() -> None:
    parser = argparse.ArgumentParser(description="Démo PySpark fin de Sprint 1 (SOC-13)")
    parser.add_argument(
        "--master",
        default="spark://spark-master:7077",
        help="URL du master Spark (ex: spark://spark-master:7077 ou local[*])",
    )
    parser.add_argument(
        "--soc9-testset",
        default="/opt/nlp-testset/testset.jsonl",
        help="Chemin optionnel vers services/nlp-service/testset_annote/testset.jsonl",
    )
    parser.add_argument(
        "--skip-fallback-check",
        action="store_true",
        help="Ignorer la comparaison avec s3a://bronze/batch_fallback/",
    )
    args = parser.parse_args()

    t_global = time.perf_counter()
    spark = build_demo_spark_session(args.master)
    report: dict = {
        "task": "SOC-13",
        "executed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "spark_version": spark.version,
        "spark_master": spark.sparkContext.master,
        "catalog": CATALOG_NAME,
        "namespace": "bronze",
    }

    parsed_dfs: dict[str, DataFrame] = {}
    try:
        # ------------------------------------------------------------------
        # 1. Lecture Iceberg Bronze + Time-travel + Cohérence Parquet/Plan B
        # ------------------------------------------------------------------
        t0 = time.perf_counter()
        bronze_checks: dict = {}
        total_iceberg = 0
        all_parquet_match = True

        for entity in ENTITIES:
            full_table = f"{CATALOG_NAME}.bronze.{entity}"
            raw_df = spark.table(full_table)
            iceberg_cnt = raw_df.count()
            total_iceberg += iceberg_cnt

            snaps = spark.sql(
                f"SELECT snapshot_id, operation, committed_at FROM {full_table}.snapshots ORDER BY committed_at"
            ).collect()
            latest_snap_id = int(snaps[-1]["snapshot_id"])
            timetravel_cnt = spark.sql(
                f"SELECT count(*) AS c FROM {full_table} VERSION AS OF {latest_snap_id}"
            ).collect()[0]["c"]

            parquet_cnt = spark.read.parquet(f"{BRONZE_PARQUET_BUCKET}/{entity}").count()
            entry = {
                "iceberg_rows": iceberg_cnt,
                "parquet_rows": parquet_cnt,
                "parquet_match": iceberg_cnt == parquet_cnt,
                "snapshots_count": len(snaps),
                "latest_snapshot_id": latest_snap_id,
                "time_travel_rows": int(timetravel_cnt),
                "time_travel_match": int(timetravel_cnt) == iceberg_cnt,
            }
            if not args.skip_fallback_check:
                fb_cnt = spark.read.parquet(f"{BRONZE_PARQUET_BUCKET}/batch_fallback/{entity}").count()
                entry["batch_fallback_rows"] = fb_cnt
                entry["batch_fallback_match"] = fb_cnt == iceberg_cnt
                all_parquet_match = all_parquet_match and entry["batch_fallback_match"]

            all_parquet_match = all_parquet_match and entry["parquet_match"] and entry["time_travel_match"]
            bronze_checks[entity] = entry
            parsed_dfs[entity] = parse_entity(raw_df, entity).cache()

        # Force materialisation des caches
        for entity in ENTITIES:
            parsed_dfs[entity].count()

        report["bronze_storage_check"] = {
            "total_rows": total_iceberg,
            "all_consistent": all_parquet_match,
            "elapsed_seconds": round(time.perf_counter() - t0, 3),
            "tables": bronze_checks,
        }

        # ------------------------------------------------------------------
        # 2. Contrôles qualité SOC-4 (nulls, doublons PK, intégrité FK)
        # ------------------------------------------------------------------
        t1 = time.perf_counter()
        pk_checks: dict = {}
        total_pk_issues = 0
        for entity in ENTITIES:
            pk = PRIMARY_KEYS[entity]
            df = parsed_dfs[entity]
            cnt = df.count()
            nulls = df.filter(F.col(pk).isNull()).count()
            distinct_cnt = df.select(pk).distinct().count()
            dups = cnt - distinct_cnt
            pk_checks[entity] = {"rows": cnt, "null_pk": nulls, "duplicate_pk": dups}
            total_pk_issues += nulls + dups

        users_df = parsed_dfs["users"]
        posts_df = parsed_dfs["posts"]
        comments_df = parsed_dfs["comments"]
        reactions_df = parsed_dfs["reactions"]
        shares_df = parsed_dfs["shares"]
        hashtags_df = parsed_dfs["hashtags"]

        fk_checks = {
            "posts_to_users_orphans": check_fk(posts_df, "user_id", users_df, "user_id"),
            "comments_to_posts_orphans": check_fk(comments_df, "post_id", posts_df, "post_id"),
            "comments_to_users_orphans": check_fk(comments_df, "user_id", users_df, "user_id"),
            "reactions_to_posts_orphans": check_fk(reactions_df, "post_id", posts_df, "post_id"),
            "reactions_to_users_orphans": check_fk(reactions_df, "user_id", users_df, "user_id"),
            "shares_to_posts_orphans": check_fk(shares_df, "post_id", posts_df, "post_id"),
            "shares_to_users_orphans": check_fk(shares_df, "user_id", users_df, "user_id"),
            "comments_reply_to_id_orphans": check_fk(
                comments_df.filter(F.col("reply_to_id").isNotNull()),
                "reply_to_id",
                comments_df,
                "comment_id",
            ),
        }

        # Cohérence temporelle : post.timestamp >= user.created_at
        post_time_violations = (
            posts_df.alias("p")
            .join(users_df.select("user_id", F.col("created_at").alias("user_created_at")).alias("u"), on="user_id")
            .filter(F.to_timestamp("p.timestamp") < F.to_timestamp("u.user_created_at"))
            .count()
        )
        # Cohérence plateforme : post.platform == user.platform
        post_platform_mismatches = (
            posts_df.alias("p")
            .join(users_df.select("user_id", F.col("platform").alias("user_platform")).alias("u"), on="user_id")
            .filter(F.col("p.platform") != F.col("u.user_platform"))
            .count()
        )

        # Parse JSON errors (toute ligne dont la PK devient null après from_json)
        total_fk_issues = sum(fk_checks.values())
        quality_ok = (
            total_pk_issues == 0
            and total_fk_issues == 0
            and post_time_violations == 0
            and post_platform_mismatches == 0
        )
        report["quality_checks"] = {
            "status": "PASS" if quality_ok else "FAIL",
            "elapsed_seconds": round(time.perf_counter() - t1, 3),
            "primary_keys": pk_checks,
            "foreign_keys": fk_checks,
            "post_time_violations": post_time_violations,
            "post_platform_mismatches": post_platform_mismatches,
        }

        # ------------------------------------------------------------------
        # 3. Agrégations démo Sprint 1 (préparation Silver / Gold)
        # ------------------------------------------------------------------
        t2 = time.perf_counter()
        posts_by_platform = [
            {"platform": r["platform"], "posts": int(r["count"])}
            for r in posts_df.groupBy("platform").count().orderBy(F.desc("count")).collect()
        ]
        posts_by_lang = {
            r["lang"]: int(r["count"])
            for r in posts_df.groupBy("lang").count().orderBy("lang").collect()
        }
        posts_by_sentiment_truth = {
            r["sentiment_truth"]: int(r["count"])
            for r in posts_df.groupBy("sentiment_truth").count().orderBy("sentiment_truth").collect()
        }

        # Engagement moyen par post : normal vs viral
        c_agg = comments_df.groupBy("post_id").agg(F.count("*").alias("comments_cnt"))
        r_agg = reactions_df.groupBy("post_id").agg(F.count("*").alias("reactions_cnt"))
        s_agg = shares_df.groupBy("post_id").agg(F.count("*").alias("shares_cnt"))
        post_eng = (
            posts_df.select("post_id", "is_viral_event", "platform")
            .join(c_agg, on="post_id", how="left")
            .join(r_agg, on="post_id", how="left")
            .join(s_agg, on="post_id", how="left")
            .fillna(0, subset=["comments_cnt", "reactions_cnt", "shares_cnt"])
        )
        viral_stats = [
            {
                "is_viral_event": bool(r["is_viral_event"]),
                "posts": int(r["posts"]),
                "avg_comments": round(float(r["avg_comments"]), 2),
                "avg_reactions": round(float(r["avg_reactions"]), 2),
                "avg_shares": round(float(r["avg_shares"]), 2),
            }
            for r in post_eng.groupBy("is_viral_event")
            .agg(
                F.count("*").alias("posts"),
                F.avg("comments_cnt").alias("avg_comments"),
                F.avg("reactions_cnt").alias("avg_reactions"),
                F.avg("shares_cnt").alias("avg_shares"),
            )
            .orderBy("is_viral_event")
            .collect()
        ]

        # Top 10 hashtags (explode + jointure référentiel hashtags)
        top_hashtags = [
            {
                "tag_name": r["tag_name"],
                "category_label": r["category_label"],
                "viral_burst_flag": bool(r["viral_burst_flag"]),
                "posts_count": int(r["posts_count"]),
            }
            for r in posts_df.select(F.explode("hashtags").alias("tag_name"))
            .groupBy("tag_name")
            .agg(F.count("*").alias("posts_count"))
            .join(hashtags_df.select("tag_name", "category_label", "viral_burst_flag"), on="tag_name", how="left")
            .orderBy(F.desc("posts_count"), F.asc("tag_name"))
            .limit(10)
            .collect()
        ]

        reactions_dist = {
            r["reaction_type"]: int(r["count"])
            for r in reactions_df.groupBy("reaction_type").count().orderBy(F.desc("count")).collect()
        }
        shares_dist = {
            r["target_channel"]: int(r["count"])
            for r in shares_df.groupBy("target_channel").count().orderBy(F.desc("count")).collect()
        }

        top_countries = [
            {"country": r["country"], "users": int(r["count"])}
            for r in users_df.groupBy(F.col("location.country").alias("country"))
            .count()
            .orderBy(F.desc("count"))
            .limit(5)
            .collect()
        ]

        top_creators = [
            {
                "username": r["username"],
                "platform": r["platform"],
                "followers_cnt": int(r["followers_cnt"]),
                "verified": bool(r["verified"]),
                "country": r["country"],
            }
            for r in users_df.select(
                "username",
                "platform",
                "followers_cnt",
                "verified",
                F.col("location.country").alias("country"),
            )
            .orderBy(F.desc("followers_cnt"))
            .limit(5)
            .collect()
        ]

        date_bounds = posts_df.agg(
            F.min("timestamp").alias("min_ts"),
            F.max("timestamp").alias("max_ts"),
        ).collect()[0]

        report["analytics_demo"] = {
            "elapsed_seconds": round(time.perf_counter() - t2, 3),
            "post_date_range": {"min": date_bounds["min_ts"], "max": date_bounds["max_ts"]},
            "posts_by_platform": posts_by_platform,
            "posts_by_lang": posts_by_lang,
            "posts_by_sentiment_truth_eval_only": posts_by_sentiment_truth,
            "engagement_normal_vs_viral": viral_stats,
            "top_10_hashtags": top_hashtags,
            "reactions_distribution": reactions_dist,
            "shares_by_channel": shares_dist,
            "top_5_countries": top_countries,
            "top_5_creators_by_followers": top_creators,
        }

        # ------------------------------------------------------------------
        # 4. Recoupement optionnel avec le jeu de test NLP SOC-9
        # ------------------------------------------------------------------
        testset_path = Path(args.soc9_testset)
        if testset_path.exists():
            # Lecture côté driver puis broadcast pour éviter tout souci de chemin worker
            ids = [
                json.loads(line)["post_id"]
                for line in testset_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            ts_df = spark.createDataFrame([(pid,) for pid in ids], ["post_id"])
            matched = ts_df.join(posts_df.select("post_id").distinct(), on="post_id", how="inner").count()
            report["soc9_testset_cross_check"] = {
                "testset_posts": len(ids),
                "matched_in_bronze_posts": matched,
                "match_rate_pct": round(100.0 * matched / len(ids), 2) if ids else 0.0,
            }

        report["total_elapsed_seconds"] = round(time.perf_counter() - t_global, 3)
        report["overall_status"] = "PASS" if (all_parquet_match and quality_ok) else "FAIL"
    finally:
        for df in parsed_dfs.values():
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
