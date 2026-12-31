"""SOC-14 — Test de robustesse Silver sur données volontairement sales / corrompues.

Vérifie que les transformations de ``silver_transforms.py`` gèrent réellement :
- Doublons UUID (conservation déterministe de la dernière version via offset / timestamp)
- JSON malformé et champs obligatoires nulls / vides
- Enums invalides (plateforme, réaction, canal de partage)
- Normalisation UTF-8 NFC (``e\\u0301`` -> ``é``), suppression de caractères de contrôle et espaces multiples
- Conversion UTC de timestamps avec offset (``+01:00`` -> heure UTC exacte et ``date_key`` ``AAAAMMJJHH``)
- Nettoyage, déduplication et explosion des hashtags (``#BigData``, ``bigdata``, ``#TechMaroc``)
"""

from __future__ import annotations

import json
import sys
import unicodedata

from pyspark.sql import SparkSession

from silver_transforms import (
    clean_comments,
    clean_hashtags,
    clean_posts,
    clean_reactions,
    clean_shares,
    clean_users,
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("SocialPulse-SOC14-DirtyData-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        # 1. Hashtags (1 doublon + 1 invalide null)
        ht_rows = [
            (json.dumps({"hashtag_id": "11111111-1111-1111-1111-111111111111", "tag_name": "#BigData", "category_label": "Tech", "viral_burst_flag": True}), "2026-12-31"),
            (json.dumps({"hashtag_id": "11111111-1111-1111-1111-111111111111", "tag_name": "bigdata", "category_label": "tech", "viral_burst_flag": True}), "2026-12-31"),
            (json.dumps({"hashtag_id": None, "tag_name": "bad", "category_label": "tech", "viral_burst_flag": False}), "2026-12-31"),
        ]
        ht_df, ht_rej, ht_stats = clean_hashtags(spark.createDataFrame(ht_rows, ["raw_json", "ingestion_date"]))
        assert ht_stats == {"bronze_rows": 3, "rejected_rows": 1, "duplicates_removed": 1, "silver_rows": 1}, ht_stats
        assert ht_df.collect()[0]["tag_name"] == "bigdata"

        # 2. Users (1 doublon offset 1 vs 5, 1 platform invalide, 1 JSON cassé, 1 offset +01:00)
        uid1 = "22222222-2222-2222-2222-222222222222"
        u_rows = [
            (json.dumps({"user_id": uid1, "platform": "X", "username": "old_name", "location": {"country": "Maroc", "region": "RSK", "city": "Rabat", "timezone": "Africa/Casablanca"}, "followers_cnt": 500, "account_type": "personal", "verified": False, "created_at": "2026-01-10T10:00:00+01:00"}), "social.users", 0, 1, "2026-12-31"),
            (json.dumps({"user_id": uid1, "platform": "x", "username": "new\u0007_name  ", "location": {"country": "Maroc", "region": "RSK", "city": "Rabat", "timezone": "Africa/Casablanca"}, "followers_cnt": 15000, "account_type": "creator", "verified": True, "created_at": "2026-01-10T10:00:00+01:00"}), "social.users", 0, 5, "2026-12-31"),
            (json.dumps({"user_id": "22222222-2222-2222-2222-222222222223", "platform": "myspace", "username": "nope", "location": {"country": "FR", "region": "IDF", "city": "Paris", "timezone": "UTC"}, "followers_cnt": 10, "account_type": "personal", "verified": False, "created_at": "2026-01-10T10:00:00Z"}), "social.users", 0, 2, "2026-12-31"),
            ("{malformed_json", "social.users", 0, 3, "2026-12-31"),
        ]
        u_df, _, u_stats = clean_users(spark.createDataFrame(u_rows, ["raw_json", "kafka_topic", "kafka_partition", "kafka_offset", "ingestion_date"]))
        assert u_stats == {"bronze_rows": 4, "rejected_rows": 2, "duplicates_removed": 1, "silver_rows": 1}, u_stats
        u_row = u_df.collect()[0]
        assert u_row["username"] == "new_name", u_row["username"]
        assert u_row["follower_tier"] == "mid", u_row["follower_tier"]
        assert u_row["created_at_utc"].hour == 9, u_row["created_at_utc"]  # 10:00+01:00 == 09:00 UTC

        # 3. Posts (NFD e\u0301 -> NFC é, doublon UUID, hashtags sales, timestamp +02:00, 1 rejet)
        pid1 = "33333333-3333-3333-3333-333333333333"
        nfd_text = "Analyse\u200B   re\u0301seau   #BigData\x00"
        p_rows = [
            (json.dumps({"post_id": pid1, "user_id": uid1, "platform": "x", "content_text": "v1", "lang": "fr", "timestamp": "2026-12-15T14:00:00+02:00", "is_viral_event": False, "hashtags": ["#BigData"], "sentiment_truth": "neutral"}), "social.posts", 0, 1, "2026-12-31"),
            (json.dumps({"post_id": pid1, "user_id": uid1, "platform": "X", "content_text": nfd_text, "lang": "FR", "timestamp": "2026-12-15T14:00:00+02:00", "is_viral_event": True, "hashtags": ["#BigData", "bigdata", "#TechMaroc "], "sentiment_truth": "positive"}), "social.posts", 0, 9, "2026-12-31"),
            (json.dumps({"post_id": "33333333-3333-3333-3333-333333333334", "user_id": uid1, "platform": "x", "content_text": "   ", "lang": "fr", "timestamp": "2026-12-15T12:00:00Z", "is_viral_event": False, "hashtags": [], "sentiment_truth": "neutral"}), "social.posts", 0, 10, "2026-12-31"),
        ]
        p_df, ph_df, _, p_stats = clean_posts(spark.createDataFrame(p_rows, ["raw_json", "kafka_topic", "kafka_partition", "kafka_offset", "ingestion_date"]), ht_df)
        assert p_stats == {"bronze_rows": 3, "rejected_rows": 1, "duplicates_removed": 1, "silver_rows": 1, "extracted_post_hashtags_rows": 2}, p_stats
        p_row = p_df.collect()[0]
        assert p_row["content_text"] == unicodedata.normalize("NFC", "Analyse réseau #BigData"), repr(p_row["content_text"])
        assert p_row["hashtags"] == ["bigdata", "techmaroc"], p_row["hashtags"]
        assert p_row["date_key"] == 2026121512, p_row["date_key"]  # 14:00+02:00 -> 12:00 UTC
        assert p_row["hour_utc"] == 12, p_row["hour_utc"]
        ph_map = {r["tag_name"]: r["category_label"] for r in ph_df.collect()}
        assert ph_map == {"bigdata": "tech", "techmaroc": "uncategorized"}, ph_map

        # 4. Comments, Reactions, Shares
        c_rows = [
            (json.dumps({"comment_id": "44444444-4444-4444-4444-444444444444", "post_id": pid1, "user_id": uid1, "platform": "x", "text": "  Tre\u0300s bon  ", "created_at": "2026-12-15T12:05:00Z", "reply_to_id": "not-a-uuid"}), "social.comments", 0, 1, "2026-12-31"),
            (json.dumps({"comment_id": "44444444-4444-4444-4444-444444444444", "post_id": pid1, "user_id": uid1, "platform": "x", "text": "Tre\u0300s bon", "created_at": "2026-12-15T12:05:00Z"}), "social.comments", 0, 2, "2026-12-31"),
        ]
        c_df, _, c_stats = clean_comments(spark.createDataFrame(c_rows, ["raw_json", "kafka_topic", "kafka_partition", "kafka_offset", "ingestion_date"]))
        assert c_stats["duplicates_removed"] == 1 and c_stats["silver_rows"] == 1
        assert c_df.collect()[0]["text"] == unicodedata.normalize("NFC", "Très bon")

        r_rows = [
            (json.dumps({"reaction_id": "55555555-5555-5555-5555-555555555555", "post_id": pid1, "user_id": uid1, "platform": "x", "reaction_type": "LIKE", "created_at": "2026-12-15T12:05:00Z"}), "social.reactions", 0, 1, "2026-12-31"),
            (json.dumps({"reaction_id": "55555555-5555-5555-5555-555555555556", "post_id": pid1, "user_id": uid1, "platform": "x", "reaction_type": "dislike", "created_at": "2026-12-15T12:05:00Z"}), "social.reactions", 0, 2, "2026-12-31"),
        ]
        r_df, _, r_stats = clean_reactions(spark.createDataFrame(r_rows, ["raw_json", "kafka_topic", "kafka_partition", "kafka_offset", "ingestion_date"]))
        assert r_stats["rejected_rows"] == 1 and r_stats["silver_rows"] == 1
        assert r_df.collect()[0]["reaction_type"] == "like"

        s_rows = [
            (json.dumps({"share_id": "66666666-6666-6666-6666-666666666666", "post_id": pid1, "user_id": uid1, "platform": "x", "target_channel": "STORY", "created_at": "2026-12-15T12:05:00Z"}), "social.shares", 0, 1, "2026-12-31"),
            (json.dumps({"share_id": "66666666-6666-6666-6666-666666666667", "post_id": pid1, "user_id": uid1, "platform": "x", "target_channel": "fax", "created_at": "2026-12-15T12:05:00Z"}), "social.shares", 0, 2, "2026-12-31"),
        ]
        s_df, _, s_stats = clean_shares(spark.createDataFrame(s_rows, ["raw_json", "kafka_topic", "kafka_partition", "kafka_offset", "ingestion_date"]))
        assert s_stats["rejected_rows"] == 1 and s_stats["silver_rows"] == 1
        assert s_df.collect()[0]["target_channel"] == "story"

        print(json.dumps({"task": "SOC-14-tests", "status": "PASS", "checks_passed": 6}, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
