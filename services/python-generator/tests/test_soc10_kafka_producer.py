"""Tests unitaires du producer Kafka SocialPulse (SOC-10)."""

from __future__ import annotations

import json

from generator.kafka_producer import TOPIC_MAPPING, extract_key, serialize_value
from generator.kafka_verify import TOPIC_TO_SCHEMA


def test_five_official_topics_mapped() -> None:
    topics = {topic for topic, _ in TOPIC_MAPPING.values()}
    assert topics == {
        "social.users",
        "social.posts",
        "social.comments",
        "social.reactions",
        "social.shares",
    }
    assert set(TOPIC_TO_SCHEMA) == topics


def test_extract_key_is_deterministic_utf8() -> None:
    rec = {"user_id": "abc-123", "post_id": "xyz-999", "platform": "x"}
    assert extract_key(rec, "user_id") == b"abc-123"
    assert extract_key(rec, "post_id") == b"xyz-999"
    assert extract_key({"platform": "tiktok"}, "missing") == b"tiktok"


def test_serialize_value_preserves_utf8_json() -> None:
    rec = {"post_id": "1", "text": "Super cours Big Data à Rabat ! #ia2027"}
    raw = serialize_value(rec)
    assert isinstance(raw, bytes)
    assert json.loads(raw.decode("utf-8")) == rec
