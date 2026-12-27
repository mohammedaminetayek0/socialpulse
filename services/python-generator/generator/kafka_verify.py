"""Vérification des 5 topics Kafka SocialPulse : partitions, offsets et conformité SOC-4."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from kafka import KafkaConsumer, TopicPartition

SERVICE_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = SERVICE_ROOT.parent.parent

TOPIC_TO_SCHEMA: dict[str, str] = {
    "social.users": "user.schema.json",
    "social.posts": "post.schema.json",
    "social.comments": "comment.schema.json",
    "social.reactions": "reaction.schema.json",
    "social.shares": "share.schema.json",
}


def verify_topics(
    bootstrap_servers: str = "localhost:9092",
    contracts_dir: Path = REPO_ROOT / "contracts",
    sample_per_topic: int = 3,
) -> dict[str, Any]:
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers.split(","),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=2500,
    )
    results: dict[str, Any] = {}
    all_ok = True

    try:
        available = set(consumer.topics())
        for topic, schema_file in TOPIC_TO_SCHEMA.items():
            if topic not in available:
                results[topic] = {"exists": False, "valid": False}
                all_ok = False
                continue

            parts = sorted(consumer.partitions_for_topic(topic) or [])
            tps = [TopicPartition(topic, p) for p in parts]
            beg = consumer.beginning_offsets(tps)
            end = consumer.end_offsets(tps)
            partition_counts = {str(tp.partition): end[tp] - beg[tp] for tp in tps}
            total_messages = sum(partition_counts.values())

            schema = json.loads((contracts_dir / schema_file).read_text(encoding="utf-8"))
            validator = Draft202012Validator(schema, format_checker=FormatChecker())

            # Consomme un petit échantillon pour valider la désérialisation JSON + schéma SOC-4
            sample_ok = 0
            sample_errors: list[str] = []
            if total_messages > 0 and sample_per_topic > 0:
                consumer.assign(tps)
                for tp in tps:
                    consumer.seek(tp, beg[tp])
                seen = 0
                for msg in consumer:
                    try:
                        payload = json.loads(msg.value.decode("utf-8"))
                        err = next(validator.iter_errors(payload), None)
                        if err:
                            sample_errors.append(err.message)
                        else:
                            sample_ok += 1
                    except Exception as exc:
                        sample_errors.append(str(exc))
                    seen += 1
                    if seen >= sample_per_topic:
                        break

            topic_ok = len(parts) > 0 and len(sample_errors) == 0
            if not topic_ok:
                all_ok = False

            results[topic] = {
                "exists": True,
                "partitions": len(parts),
                "messages_total": total_messages,
                "messages_by_partition": partition_counts,
                "sample_checked": sample_ok + len(sample_errors),
                "sample_valid": sample_ok,
                "sample_errors": sample_errors[:3],
                "valid": topic_ok,
            }
    finally:
        consumer.close()

    return {
        "task": "SOC-10",
        "bootstrap_servers": bootstrap_servers,
        "all_topics_valid": all_ok,
        "total_messages_all_topics": sum(r.get("messages_total", 0) for r in results.values()),
        "topics": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Vérificateur des 5 topics Kafka (SOC-10)")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--contracts-dir", type=Path, default=REPO_ROOT / "contracts")
    parser.add_argument("--sample", type=int, default=3)
    args = parser.parse_args()
    report = verify_topics(
        bootstrap_servers=args.bootstrap_servers,
        contracts_dir=args.contracts_dir,
        sample_per_topic=args.sample,
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))
    if not report["all_topics_valid"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
