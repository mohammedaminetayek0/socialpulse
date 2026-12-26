"""Validation stricte SOC-4 (JSON Schema Draft 2020-12) et règles inter-entités."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker


def _parse_utc(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def _load_validator(schema_path: Path) -> Draft202012Validator:
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def _iter_jsonl(path: Path):
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def validate_dataset(output_dir: Path, contracts_dir: Path) -> dict[str, Any]:
    """Valide hashtags.jsonl, users.jsonl et posts.jsonl contre les schémas SOC-4."""
    hashtag_val = _load_validator(contracts_dir / "hashtag.schema.json")
    user_val = _load_validator(contracts_dir / "user.schema.json")
    post_val = _load_validator(contracts_dir / "post.schema.json")

    errors: list[str] = []

    # 1. Hashtags
    hashtag_ids: set[str] = set()
    hashtag_names: set[str] = set()
    n_hashtags = 0
    for rec in _iter_jsonl(output_dir / "hashtags.jsonl"):
        n_hashtags += 1
        err = next(hashtag_val.iter_errors(rec), None)
        if err:
            errors.append(f"hashtag[{n_hashtags}]: {err.message}")
        hid = rec["hashtag_id"]
        if hid in hashtag_ids:
            errors.append(f"hashtag duplicate id: {hid}")
        hashtag_ids.add(hid)
        hashtag_names.add(rec["tag_name"])

    # 2. Users
    user_created: dict[str, datetime] = {}
    user_platform: dict[str, str] = {}
    n_users = 0
    for rec in _iter_jsonl(output_dir / "users.jsonl"):
        n_users += 1
        err = next(user_val.iter_errors(rec), None)
        if err:
            errors.append(f"user[{n_users}]: {err.message}")
        uid = rec["user_id"]
        if uid in user_created:
            errors.append(f"user duplicate id: {uid}")
        user_created[uid] = _parse_utc(rec["created_at"])
        user_platform[uid] = rec["platform"]

    # 3. Posts (+ contraintes hors schéma SOC-4)
    post_ids: set[str] = set()
    n_posts = 0
    fk_violations = 0
    time_violations = 0
    platform_mismatches = 0
    for rec in _iter_jsonl(output_dir / "posts.jsonl"):
        n_posts += 1
        err = next(post_val.iter_errors(rec), None)
        if err:
            errors.append(f"post[{n_posts}]: {err.message}")
        pid = rec["post_id"]
        if pid in post_ids:
            errors.append(f"post duplicate id: {pid}")
        post_ids.add(pid)

        uid = rec["user_id"]
        if uid not in user_created:
            fk_violations += 1
            if fk_violations <= 5:
                errors.append(f"post[{n_posts}] orphan user_id: {uid}")
        else:
            if _parse_utc(rec["timestamp"]) < user_created[uid]:
                time_violations += 1
                if time_violations <= 5:
                    errors.append(f"post[{n_posts}] timestamp < user.created_at")
            if rec["platform"] != user_platform[uid]:
                platform_mismatches += 1
                if platform_mismatches <= 5:
                    errors.append(f"post[{n_posts}] platform mismatch with author")

    return {
        "valid": len(errors) == 0,
        "counts": {"hashtags": n_hashtags, "users": n_users, "posts": n_posts},
        "fk_violations": fk_violations,
        "time_violations": time_violations,
        "platform_mismatches": platform_mismatches,
        "error_count": len(errors),
        "sample_errors": errors[:10],
    }
