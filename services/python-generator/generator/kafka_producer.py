"""Producer Kafka pour publier les JSONL SocialPulse vers les 5 topics (SOC-10).

Mapping officiel (conforme à docs/validation_contrats.md) :
  - users.jsonl     -> social.users
  - posts.jsonl     -> social.posts
  - comments.jsonl  -> social.comments
  - reactions.jsonl -> social.reactions
  - shares.jsonl    -> social.shares

Exemples :
  python -m generator.kafka_producer --data-dir ../../data/generated/dev
  python -m generator.kafka_producer --data-dir ../../data/generated/dev --limit 500
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Any

from kafka import KafkaProducer

SERVICE_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = SERVICE_ROOT.parent.parent

# Mapping fichier JSONL -> (topic Kafka, champ utilisé comme clé de partitionnement)
TOPIC_MAPPING: dict[str, tuple[str, str]] = {
    "users.jsonl": ("social.users", "user_id"),
    "posts.jsonl": ("social.posts", "user_id"),
    "comments.jsonl": ("social.comments", "post_id"),
    "reactions.jsonl": ("social.reactions", "post_id"),
    "shares.jsonl": ("social.shares", "post_id"),
}


def extract_key(record: dict[str, Any], key_field: str) -> bytes:
    """Construit une clé UTF-8 déterministe pour un partitionnement équilibré."""
    value = record.get(key_field) or record.get("platform") or "unknown"
    return str(value).encode("utf-8")


def serialize_value(record: dict[str, Any]) -> bytes:
    """Sérialise un enregistrement JSON en UTF-8 compact."""
    return json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def build_producer(bootstrap_servers: str, linger_ms: int = 10, batch_size: int = 65536) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        acks="all",
        retries=5,
        linger_ms=linger_ms,
        batch_size=batch_size,
        compression_type="gzip",
    )


def publish_dataset(
    data_dir: Path,
    bootstrap_servers: str = "localhost:9092",
    limit_per_topic: int | None = None,
    entities: list[str] | None = None,
) -> dict[str, Any]:
    """Publie les JSONL générés dans les 5 topics Kafka et retourne les métriques."""
    producer = build_producer(bootstrap_servers)
    per_topic: dict[str, dict[str, Any]] = {}
    total_sent = 0
    t_global = time.perf_counter()

    selected = set(entities) if entities else None

    try:
        for filename, (topic, key_field) in TOPIC_MAPPING.items():
            short_name = filename.replace(".jsonl", "")
            if selected is not None and short_name not in selected:
                continue

            fpath = data_dir / filename
            if not fpath.exists():
                raise FileNotFoundError(f"Fichier introuvable : {fpath}")

            sent = 0
            t0 = time.perf_counter()
            with fpath.open("r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    record = json.loads(line)
                    producer.send(
                        topic,
                        key=extract_key(record, key_field),
                        value=serialize_value(record),
                    )
                    sent += 1
                    if limit_per_topic is not None and sent >= limit_per_topic:
                        break

            producer.flush()
            dt = round(time.perf_counter() - t0, 3)
            per_topic[topic] = {
                "file": filename,
                "key_field": key_field,
                "sent": sent,
                "elapsed_seconds": dt,
                "events_per_sec": round(sent / dt, 1) if dt > 0 else None,
            }
            total_sent += sent
    finally:
        producer.close()

    total_elapsed = round(time.perf_counter() - t_global, 3)
    return {
        "task": "SOC-10",
        "bootstrap_servers": bootstrap_servers,
        "data_dir": str(data_dir),
        "limit_per_topic": limit_per_topic,
        "total_sent": total_sent,
        "total_elapsed_seconds": total_elapsed,
        "overall_events_per_sec": round(total_sent / total_elapsed, 1) if total_elapsed > 0 else None,
        "topics": per_topic,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Producer Kafka SocialPulse (SOC-10)")
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Adresse Kafka (hôte: localhost:9092, Docker: kafka-broker:29092)",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=REPO_ROOT / "data" / "generated" / "dev",
        help="Répertoire contenant les fichiers JSONL SOC-6/SOC-8",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Nombre maximal de messages envoyés par topic (optionnel)",
    )
    parser.add_argument(
        "--entities",
        nargs="+",
        choices=["users", "posts", "comments", "reactions", "shares"],
        default=None,
        help="Filtrer certains flux (par défaut : les 5 topics)",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    summary = publish_dataset(
        data_dir=args.data_dir,
        bootstrap_servers=args.bootstrap_servers,
        limit_per_topic=args.limit,
        entities=args.entities,
    )
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
