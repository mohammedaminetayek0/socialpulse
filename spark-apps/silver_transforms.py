"""SOC-14 — Transformations PySpark pures pour la couche Silver (nettoyage, dédup, normalisation).

Fonctions réutilisables par ``transform_silver.py`` (cluster) et ``test_silver_quality.py`` (tests) :
- Parsing JSON typé selon les 6 contrats ``SOC-4``
- Normalisation texte UTF-8 NFC + suppression des caractères de contrôle + trim / espaces simples
- Normalisation temporelle stricte en UTC + calcul ``event_date`` / ``date_key`` (``AAAAMMJJHH`` pour ``dw.dim_date``)
- Filtrage des lignes invalides / nulls obligatoires (avec séparation ``(clean_df, rejected_df)``)
- Déduplication UUID déterministe par clé primaire via ``Window.partitionBy(...)``
- Normalisation et explosion des hashtags vers ``post_hashtags``
"""

from __future__ import annotations

import re
import unicodedata
from typing import Dict, List, Optional, Tuple

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Schémas stricts alignés sur contracts/*.schema.json (SOC-4)
# ---------------------------------------------------------------------------
VALID_PLATFORMS = ["x", "instagram", "tiktok", "reddit"]
VALID_LANGS = ["fr", "en"]
VALID_SENTIMENTS = ["positive", "neutral", "negative"]
VALID_ACCOUNT_TYPES = ["personal", "creator", "brand"]
VALID_REACTIONS = ["like", "love", "haha", "wow", "sad", "angry"]
VALID_SHARE_CHANNELS = ["feed", "story", "direct", "external"]

UUID_REGEX = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
TAG_CLEAN_REGEX = r"^[^#\s]+$"

HASHTAG_SCHEMA = StructType(
    [
        StructField("hashtag_id", StringType(), True),
        StructField("tag_name", StringType(), True),
        StructField("category_label", StringType(), True),
        StructField("viral_burst_flag", BooleanType(), True),
    ]
)

LOCATION_SCHEMA = StructType(
    [
        StructField("country", StringType(), True),
        StructField("region", StringType(), True),
        StructField("city", StringType(), True),
        StructField("timezone", StringType(), True),
    ]
)

USER_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), True),
        StructField("platform", StringType(), True),
        StructField("username", StringType(), True),
        StructField("location", LOCATION_SCHEMA, True),
        StructField("followers_cnt", IntegerType(), True),
        StructField("account_type", StringType(), True),
        StructField("verified", BooleanType(), True),
        StructField("created_at", StringType(), True),
    ]
)

POST_SCHEMA = StructType(
    [
        StructField("post_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("platform", StringType(), True),
        StructField("content_text", StringType(), True),
        StructField("lang", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("is_viral_event", BooleanType(), True),
        StructField("hashtags", ArrayType(StringType(), True), True),
        StructField("sentiment_truth", StringType(), True),
    ]
)

COMMENT_SCHEMA = StructType(
    [
        StructField("comment_id", StringType(), True),
        StructField("post_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("platform", StringType(), True),
        StructField("text", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("reply_to_id", StringType(), True),
    ]
)

REACTION_SCHEMA = StructType(
    [
        StructField("reaction_id", StringType(), True),
        StructField("post_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("platform", StringType(), True),
        StructField("reaction_type", StringType(), True),
        StructField("created_at", StringType(), True),
    ]
)

SHARE_SCHEMA = StructType(
    [
        StructField("share_id", StringType(), True),
        StructField("post_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("platform", StringType(), True),
        StructField("target_channel", StringType(), True),
        StructField("created_at", StringType(), True),
    ]
)

# ---------------------------------------------------------------------------
# Normalisation UTF-8 NFC & nettoyage texte
# ---------------------------------------------------------------------------
_CTRL_CHARS_RE = re.compile(r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F\u200B-\u200D\uFEFF]")
_MULTI_SPACE_RE = re.compile(r"\s+")


def _normalize_text_nfc(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    normalized = unicodedata.normalize("NFC", value)
    normalized = _CTRL_CHARS_RE.sub("", normalized)
    normalized = _MULTI_SPACE_RE.sub(" ", normalized).strip()
    return normalized


normalize_text_udf = F.udf(_normalize_text_nfc, StringType())


def _normalize_tag_name(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    tag = unicodedata.normalize("NFC", value)
    tag = _CTRL_CHARS_RE.sub("", tag).strip().lstrip("#").lower()
    tag = _MULTI_SPACE_RE.sub("", tag)
    return tag if tag else None


normalize_tag_udf = F.udf(_normalize_tag_name, StringType())


def _normalize_hashtags_array(tags: Optional[List[Optional[str]]]) -> List[str]:
    if not tags:
        return []
    seen = set()
    cleaned: List[str] = []
    for raw in tags:
        tag = _normalize_tag_name(raw)
        if tag and tag not in seen:
            seen.add(tag)
            cleaned.append(tag)
    cleaned.sort()
    return cleaned


normalize_hashtags_udf = F.udf(_normalize_hashtags_array, ArrayType(StringType(), False))


def _norm_enum(col_name: str) -> Column:
    return F.lower(F.trim(F.col(col_name)))


def _parse_utc_ts(col: Column) -> Column:
    """Convertit un timestamp ISO-8601 (Z ou offset +01:00/-05:00) en TIMESTAMP UTC."""
    # En session UTC, to_timestamp gère à la fois 'Z' et les offsets explicites (+01:00, etc.)
    return F.to_timestamp(F.trim(col))


def _date_key_hour(ts_col: Column) -> Column:
    """Clé entière AAAAMMJJHH alignée sur dw.dim_date (SOC-12)."""
    return F.date_format(ts_col, "yyyyMMddHH").cast("int")


def _extract_raw_and_meta(raw_df: DataFrame, schema: StructType, has_kafka: bool) -> DataFrame:
    parsed_col = F.from_json(F.col("raw_json"), schema).alias("d")
    meta_cols = [F.col("raw_json").alias("_raw_json"), F.col("ingestion_date").alias("bronze_ingestion_date")]
    if has_kafka and "kafka_offset" in raw_df.columns:
        meta_cols.extend(
            [
                F.col("kafka_topic"),
                F.col("kafka_partition"),
                F.col("kafka_offset").cast("bigint").alias("kafka_offset"),
            ]
        )
    else:
        meta_cols.extend(
            [
                F.lit(None).cast("string").alias("kafka_topic"),
                F.lit(None).cast("int").alias("kafka_partition"),
                F.lit(-1).cast("bigint").alias("kafka_offset"),
            ]
        )
    return raw_df.select(parsed_col, *meta_cols).select("d.*", "_raw_json", "bronze_ingestion_date", "kafka_topic", "kafka_partition", "kafka_offset")


def _split_valid_and_rejected(df: DataFrame, valid_cond: Column, reason_col: Column) -> Tuple[DataFrame, DataFrame]:
    valid_df = df.filter(valid_cond)
    rejected_df = df.filter(~F.coalesce(valid_cond, F.lit(False))).withColumn("reject_reason", reason_col)
    return valid_df, rejected_df


def _deduplicate_uuid(df: DataFrame, pk_col: str, order_cols: List[Column]) -> Tuple[DataFrame, int]:
    """Déduplique de façon déterministe sur ``pk_col`` et retourne ``(dedup_df, duplicates_removed)``."""
    before_cnt = df.count()
    w = Window.partitionBy(pk_col).orderBy(*order_cols)
    dedup_df = df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
    after_cnt = dedup_df.count()
    return dedup_df, before_cnt - after_cnt


def _is_valid_uuid(col_name: str) -> Column:
    return F.col(col_name).isNotNull() & F.col(col_name).rlike(UUID_REGEX)


# ---------------------------------------------------------------------------
# Pipelines Silver par entité
# ---------------------------------------------------------------------------
def clean_hashtags(raw_df: DataFrame) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    base = _extract_raw_and_meta(raw_df, HASHTAG_SCHEMA, has_kafka=False)
    bronze_cnt = base.count()

    staged = (
        base.withColumn("hashtag_id", F.lower(F.trim(F.col("hashtag_id"))))
        .withColumn("tag_name", normalize_tag_udf(F.col("tag_name")))
        .withColumn("category_label", F.lower(normalize_text_udf(F.col("category_label"))))
        .withColumn("viral_burst_flag", F.coalesce(F.col("viral_burst_flag"), F.lit(False)))
    )

    valid_cond = (
        _is_valid_uuid("hashtag_id")
        & F.col("tag_name").isNotNull()
        & (F.length("tag_name") > 0)
        & F.col("tag_name").rlike(TAG_CLEAN_REGEX)
        & F.col("category_label").isNotNull()
        & (F.length("category_label") > 0)
    )
    reason = F.when(~_is_valid_uuid("hashtag_id"), F.lit("invalid_or_null_hashtag_id")).otherwise(
        F.lit("invalid_tag_or_category")
    )
    valid_df, rejected_df = _split_valid_and_rejected(staged, valid_cond, reason)
    rejected_cnt = rejected_df.count()

    dedup_df, dups_removed = _deduplicate_uuid(
        valid_df, "hashtag_id", [F.col("tag_name").asc(), F.col("bronze_ingestion_date").desc()]
    )

    final_df = dedup_df.select(
        "hashtag_id",
        "tag_name",
        "category_label",
        "viral_burst_flag",
        "bronze_ingestion_date",
        F.current_timestamp().alias("silver_processed_at_utc"),
    )
    stats = {
        "bronze_rows": bronze_cnt,
        "rejected_rows": rejected_cnt,
        "duplicates_removed": dups_removed,
        "silver_rows": final_df.count(),
    }
    return final_df, rejected_df.select("_raw_json", "reject_reason", "bronze_ingestion_date"), stats


def clean_users(raw_df: DataFrame) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    base = _extract_raw_and_meta(raw_df, USER_SCHEMA, has_kafka=True)
    bronze_cnt = base.count()

    staged = (
        base.withColumn("user_id", F.lower(F.trim(F.col("user_id"))))
        .withColumn("platform", _norm_enum("platform"))
        .withColumn("username", normalize_text_udf(F.col("username")))
        .withColumn("account_type", _norm_enum("account_type"))
        .withColumn("verified", F.coalesce(F.col("verified"), F.lit(False)))
        .withColumn("country", F.coalesce(normalize_text_udf(F.col("location.country")), F.lit("unknown")))
        .withColumn("region", F.coalesce(normalize_text_udf(F.col("location.region")), F.lit("unknown")))
        .withColumn("city", F.coalesce(normalize_text_udf(F.col("location.city")), F.lit("unknown")))
        .withColumn("timezone", F.coalesce(F.trim(F.col("location.timezone")), F.lit("UTC")))
        .withColumn("created_at_utc", _parse_utc_ts(F.col("created_at")))
    )

    valid_cond = (
        _is_valid_uuid("user_id")
        & F.col("platform").isin(VALID_PLATFORMS)
        & F.col("username").isNotNull()
        & (F.length("username") > 0)
        & F.col("account_type").isin(VALID_ACCOUNT_TYPES)
        & F.col("followers_cnt").isNotNull()
        & (F.col("followers_cnt") >= 0)
        & F.col("created_at_utc").isNotNull()
    )
    reason = (
        F.when(~_is_valid_uuid("user_id"), F.lit("invalid_or_null_user_id"))
        .when(~F.col("platform").isin(VALID_PLATFORMS), F.lit("invalid_platform"))
        .when(F.col("created_at_utc").isNull(), F.lit("invalid_timestamp"))
        .otherwise(F.lit("invalid_user_fields"))
    )
    valid_df, rejected_df = _split_valid_and_rejected(staged, valid_cond, reason)
    rejected_cnt = rejected_df.count()

    dedup_df, dups_removed = _deduplicate_uuid(
        valid_df,
        "user_id",
        [F.col("created_at_utc").desc_nulls_last(), F.col("kafka_offset").desc_nulls_last()],
    )

    follower_tier = (
        F.when(F.col("followers_cnt") < 1000, F.lit("nano"))
        .when(F.col("followers_cnt") < 10000, F.lit("micro"))
        .when(F.col("followers_cnt") < 50000, F.lit("mid"))
        .when(F.col("followers_cnt") < 200000, F.lit("macro"))
        .otherwise(F.lit("mega"))
    )

    final_df = dedup_df.select(
        "user_id",
        "platform",
        "username",
        "country",
        "region",
        "city",
        "timezone",
        "followers_cnt",
        follower_tier.alias("follower_tier"),
        "account_type",
        "verified",
        "created_at_utc",
        F.to_date("created_at_utc").alias("created_date"),
        "bronze_ingestion_date",
        F.current_timestamp().alias("silver_processed_at_utc"),
    )
    stats = {
        "bronze_rows": bronze_cnt,
        "rejected_rows": rejected_cnt,
        "duplicates_removed": dups_removed,
        "silver_rows": final_df.count(),
    }
    return final_df, rejected_df.select("_raw_json", "reject_reason", "bronze_ingestion_date"), stats


def clean_posts(raw_df: DataFrame, silver_hashtags_df: DataFrame) -> Tuple[DataFrame, DataFrame, DataFrame, Dict[str, int]]:
    base = _extract_raw_and_meta(raw_df, POST_SCHEMA, has_kafka=True)
    bronze_cnt = base.count()

    staged = (
        base.withColumn("post_id", F.lower(F.trim(F.col("post_id"))))
        .withColumn("user_id", F.lower(F.trim(F.col("user_id"))))
        .withColumn("platform", _norm_enum("platform"))
        .withColumn("content_text", normalize_text_udf(F.col("content_text")))
        .withColumn("lang", _norm_enum("lang"))
        .withColumn("sentiment_truth", _norm_enum("sentiment_truth"))
        .withColumn("is_viral_event", F.coalesce(F.col("is_viral_event"), F.lit(False)))
        .withColumn("hashtags", normalize_hashtags_udf(F.col("hashtags")))
        .withColumn("timestamp_utc", _parse_utc_ts(F.col("timestamp")))
    )

    valid_cond = (
        _is_valid_uuid("post_id")
        & _is_valid_uuid("user_id")
        & F.col("platform").isin(VALID_PLATFORMS)
        & F.col("content_text").isNotNull()
        & (F.length("content_text") > 0)
        & F.col("lang").isin(VALID_LANGS)
        & F.col("sentiment_truth").isin(VALID_SENTIMENTS)
        & F.col("timestamp_utc").isNotNull()
    )
    reason = (
        F.when(~_is_valid_uuid("post_id"), F.lit("invalid_or_null_post_id"))
        .when(~_is_valid_uuid("user_id"), F.lit("invalid_or_null_user_id"))
        .when(~F.col("platform").isin(VALID_PLATFORMS), F.lit("invalid_platform"))
        .when(F.col("timestamp_utc").isNull(), F.lit("invalid_timestamp"))
        .otherwise(F.lit("invalid_post_fields"))
    )
    valid_df, rejected_df = _split_valid_and_rejected(staged, valid_cond, reason)
    rejected_cnt = rejected_df.count()

    dedup_df, dups_removed = _deduplicate_uuid(
        valid_df,
        "post_id",
        [F.col("timestamp_utc").desc_nulls_last(), F.col("kafka_offset").desc_nulls_last()],
    )

    posts_silver = dedup_df.select(
        "post_id",
        "user_id",
        "platform",
        "content_text",
        F.length("content_text").cast("int").alias("content_len"),
        "lang",
        "timestamp_utc",
        F.to_date("timestamp_utc").alias("event_date"),
        F.hour("timestamp_utc").cast("smallint").alias("hour_utc"),
        _date_key_hour(F.col("timestamp_utc")).alias("date_key"),
        "is_viral_event",
        "hashtags",
        F.size("hashtags").cast("int").alias("hashtags_cnt"),
        "sentiment_truth",
        "bronze_ingestion_date",
        F.current_timestamp().alias("silver_processed_at_utc"),
    )

    # Extraction & normalisation de la table de liaison silver.post_hashtags
    post_hashtags_silver = (
        posts_silver.select(
            "post_id",
            "platform",
            "event_date",
            "date_key",
            "is_viral_event",
            F.explode("hashtags").alias("tag_name"),
        )
        .join(
            silver_hashtags_df.select("tag_name", "hashtag_id", "category_label", "viral_burst_flag"),
            on="tag_name",
            how="left",
        )
        .withColumn("category_label", F.coalesce(F.col("category_label"), F.lit("uncategorized")))
        .withColumn("viral_burst_flag", F.coalesce(F.col("viral_burst_flag"), F.lit(False)))
        .select(
            "post_id",
            "tag_name",
            "hashtag_id",
            "category_label",
            "viral_burst_flag",
            "platform",
            "event_date",
            "date_key",
            "is_viral_event",
            F.current_timestamp().alias("silver_processed_at_utc"),
        )
    )

    stats = {
        "bronze_rows": bronze_cnt,
        "rejected_rows": rejected_cnt,
        "duplicates_removed": dups_removed,
        "silver_rows": posts_silver.count(),
        "extracted_post_hashtags_rows": post_hashtags_silver.count(),
    }
    return posts_silver, post_hashtags_silver, rejected_df.select("_raw_json", "reject_reason", "bronze_ingestion_date"), stats


def clean_comments(raw_df: DataFrame) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    base = _extract_raw_and_meta(raw_df, COMMENT_SCHEMA, has_kafka=True)
    bronze_cnt = base.count()

    staged = (
        base.withColumn("comment_id", F.lower(F.trim(F.col("comment_id"))))
        .withColumn("post_id", F.lower(F.trim(F.col("post_id"))))
        .withColumn("user_id", F.lower(F.trim(F.col("user_id"))))
        .withColumn("platform", _norm_enum("platform"))
        .withColumn("text", normalize_text_udf(F.col("text")))
        .withColumn(
            "reply_to_id",
            F.when(
                F.col("reply_to_id").isNotNull() & F.trim(F.col("reply_to_id")).rlike(UUID_REGEX),
                F.lower(F.trim(F.col("reply_to_id"))),
            ).otherwise(F.lit(None).cast("string")),
        )
        .withColumn("created_at_utc", _parse_utc_ts(F.col("created_at")))
    )

    valid_cond = (
        _is_valid_uuid("comment_id")
        & _is_valid_uuid("post_id")
        & _is_valid_uuid("user_id")
        & F.col("platform").isin(VALID_PLATFORMS)
        & F.col("text").isNotNull()
        & (F.length("text") > 0)
        & F.col("created_at_utc").isNotNull()
    )
    reason = (
        F.when(~_is_valid_uuid("comment_id"), F.lit("invalid_or_null_comment_id"))
        .when(~F.col("platform").isin(VALID_PLATFORMS), F.lit("invalid_platform"))
        .when(F.col("created_at_utc").isNull(), F.lit("invalid_timestamp"))
        .otherwise(F.lit("invalid_comment_fields"))
    )
    valid_df, rejected_df = _split_valid_and_rejected(staged, valid_cond, reason)
    rejected_cnt = rejected_df.count()

    dedup_df, dups_removed = _deduplicate_uuid(
        valid_df,
        "comment_id",
        [F.col("created_at_utc").desc_nulls_last(), F.col("kafka_offset").desc_nulls_last()],
    )

    final_df = dedup_df.select(
        "comment_id",
        "post_id",
        "user_id",
        "platform",
        "text",
        F.length("text").cast("int").alias("text_len"),
        "reply_to_id",
        F.col("reply_to_id").isNotNull().alias("is_reply"),
        "created_at_utc",
        F.to_date("created_at_utc").alias("event_date"),
        _date_key_hour(F.col("created_at_utc")).alias("date_key"),
        "bronze_ingestion_date",
        F.current_timestamp().alias("silver_processed_at_utc"),
    )
    stats = {
        "bronze_rows": bronze_cnt,
        "rejected_rows": rejected_cnt,
        "duplicates_removed": dups_removed,
        "silver_rows": final_df.count(),
    }
    return final_df, rejected_df.select("_raw_json", "reject_reason", "bronze_ingestion_date"), stats


def clean_reactions(raw_df: DataFrame) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    base = _extract_raw_and_meta(raw_df, REACTION_SCHEMA, has_kafka=True)
    bronze_cnt = base.count()

    staged = (
        base.withColumn("reaction_id", F.lower(F.trim(F.col("reaction_id"))))
        .withColumn("post_id", F.lower(F.trim(F.col("post_id"))))
        .withColumn("user_id", F.lower(F.trim(F.col("user_id"))))
        .withColumn("platform", _norm_enum("platform"))
        .withColumn("reaction_type", _norm_enum("reaction_type"))
        .withColumn("created_at_utc", _parse_utc_ts(F.col("created_at")))
    )

    valid_cond = (
        _is_valid_uuid("reaction_id")
        & _is_valid_uuid("post_id")
        & _is_valid_uuid("user_id")
        & F.col("platform").isin(VALID_PLATFORMS)
        & F.col("reaction_type").isin(VALID_REACTIONS)
        & F.col("created_at_utc").isNotNull()
    )
    reason = (
        F.when(~_is_valid_uuid("reaction_id"), F.lit("invalid_or_null_reaction_id"))
        .when(~F.col("reaction_type").isin(VALID_REACTIONS), F.lit("invalid_reaction_type"))
        .when(F.col("created_at_utc").isNull(), F.lit("invalid_timestamp"))
        .otherwise(F.lit("invalid_reaction_fields"))
    )
    valid_df, rejected_df = _split_valid_and_rejected(staged, valid_cond, reason)
    rejected_cnt = rejected_df.count()

    dedup_df, dups_removed = _deduplicate_uuid(
        valid_df,
        "reaction_id",
        [F.col("created_at_utc").desc_nulls_last(), F.col("kafka_offset").desc_nulls_last()],
    )

    final_df = dedup_df.select(
        "reaction_id",
        "post_id",
        "user_id",
        "platform",
        "reaction_type",
        "created_at_utc",
        F.to_date("created_at_utc").alias("event_date"),
        _date_key_hour(F.col("created_at_utc")).alias("date_key"),
        "bronze_ingestion_date",
        F.current_timestamp().alias("silver_processed_at_utc"),
    )
    stats = {
        "bronze_rows": bronze_cnt,
        "rejected_rows": rejected_cnt,
        "duplicates_removed": dups_removed,
        "silver_rows": final_df.count(),
    }
    return final_df, rejected_df.select("_raw_json", "reject_reason", "bronze_ingestion_date"), stats


def clean_shares(raw_df: DataFrame) -> Tuple[DataFrame, DataFrame, Dict[str, int]]:
    base = _extract_raw_and_meta(raw_df, SHARE_SCHEMA, has_kafka=True)
    bronze_cnt = base.count()

    staged = (
        base.withColumn("share_id", F.lower(F.trim(F.col("share_id"))))
        .withColumn("post_id", F.lower(F.trim(F.col("post_id"))))
        .withColumn("user_id", F.lower(F.trim(F.col("user_id"))))
        .withColumn("platform", _norm_enum("platform"))
        .withColumn("target_channel", _norm_enum("target_channel"))
        .withColumn("created_at_utc", _parse_utc_ts(F.col("created_at")))
    )

    valid_cond = (
        _is_valid_uuid("share_id")
        & _is_valid_uuid("post_id")
        & _is_valid_uuid("user_id")
        & F.col("platform").isin(VALID_PLATFORMS)
        & F.col("target_channel").isin(VALID_SHARE_CHANNELS)
        & F.col("created_at_utc").isNotNull()
    )
    reason = (
        F.when(~_is_valid_uuid("share_id"), F.lit("invalid_or_null_share_id"))
        .when(~F.col("target_channel").isin(VALID_SHARE_CHANNELS), F.lit("invalid_target_channel"))
        .when(F.col("created_at_utc").isNull(), F.lit("invalid_timestamp"))
        .otherwise(F.lit("invalid_share_fields"))
    )
    valid_df, rejected_df = _split_valid_and_rejected(staged, valid_cond, reason)
    rejected_cnt = rejected_df.count()

    dedup_df, dups_removed = _deduplicate_uuid(
        valid_df,
        "share_id",
        [F.col("created_at_utc").desc_nulls_last(), F.col("kafka_offset").desc_nulls_last()],
    )

    final_df = dedup_df.select(
        "share_id",
        "post_id",
        "user_id",
        "platform",
        "target_channel",
        "created_at_utc",
        F.to_date("created_at_utc").alias("event_date"),
        _date_key_hour(F.col("created_at_utc")).alias("date_key"),
        "bronze_ingestion_date",
        F.current_timestamp().alias("silver_processed_at_utc"),
    )
    stats = {
        "bronze_rows": bronze_cnt,
        "rejected_rows": rejected_cnt,
        "duplicates_removed": dups_removed,
        "silver_rows": final_df.count(),
    }
    return final_df, rejected_df.select("_raw_json", "reject_reason", "bronze_ingestion_date"), stats
