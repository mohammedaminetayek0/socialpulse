"""Validation stricte SOC-4 (JSON Schema Draft 2020-12) et règles inter-entités (SOC-6 & SOC-8)."""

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


def validate_dataset(
    output_dir: Path,
    contracts_dir: Path,
    include_interactions: bool = True,
) -> dict[str, Any]:
    """Valide les JSONL générés contre tous les schémas SOC-4 et contraintes métier."""
    hashtag_val = _load_validator(contracts_dir / "hashtag.schema.json")
    user_val = _load_validator(contracts_dir / "user.schema.json")
    post_val = _load_validator(contracts_dir / "post.schema.json")

    errors: list[str] = []

    # 1. Hashtags
    hashtag_ids: set[str] = set()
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

    # 3. Posts
    post_ts: dict[str, datetime] = {}
    post_platform: dict[str, str] = {}
    n_posts = 0
    fk_violations = 0
    time_violations = 0
    platform_mismatches = 0
    reply_violations = 0
    for rec in _iter_jsonl(output_dir / "posts.jsonl"):
        n_posts += 1
        err = next(post_val.iter_errors(rec), None)
        if err:
            errors.append(f"post[{n_posts}]: {err.message}")
        pid = rec["post_id"]
        if pid in post_ts:
            errors.append(f"post duplicate id: {pid}")
        pts = _parse_utc(rec["timestamp"])
        post_ts[pid] = pts
        post_platform[pid] = rec["platform"]

        uid = rec["user_id"]
        if uid not in user_created:
            fk_violations += 1
            if fk_violations <= 5:
                errors.append(f"post[{n_posts}] orphan user_id: {uid}")
        else:
            if pts < user_created[uid]:
                time_violations += 1
                if time_violations <= 5:
                    errors.append(f"post[{n_posts}] timestamp < user.created_at")
            if rec["platform"] != user_platform[uid]:
                platform_mismatches += 1
                if platform_mismatches <= 5:
                    errors.append(f"post[{n_posts}] platform mismatch with author")

    counts = {"hashtags": n_hashtags, "users": n_users, "posts": n_posts}

    # 4. Interactions (SOC-8) : comments, reactions, shares
    if include_interactions:
        comment_val = _load_validator(contracts_dir / "comment.schema.json")
        reaction_val = _load_validator(contracts_dir / "reaction.schema.json")
        share_val = _load_validator(contracts_dir / "share.schema.json")

        # Comments
        comment_meta: dict[str, tuple[str, datetime]] = {}
        n_comments = 0
        for rec in _iter_jsonl(output_dir / "comments.jsonl"):
            n_comments += 1
            err = next(comment_val.iter_errors(rec), None)
            if err:
                errors.append(f"comment[{n_comments}]: {err.message}")
            cid = rec["comment_id"]
            if cid in comment_meta:
                errors.append(f"comment duplicate id: {cid}")
            cts = _parse_utc(rec["created_at"])
            pid, uid = rec["post_id"], rec["user_id"]
            if pid not in post_ts or uid not in user_created:
                fk_violations += 1
                if fk_violations <= 5:
                    errors.append(f"comment[{n_comments}] orphan post_id/user_id")
            else:
                if cts < post_ts[pid] or cts < user_created[uid]:
                    time_violations += 1
                    if time_violations <= 5:
                        errors.append(f"comment[{n_comments}] created_at < post/user")
                if rec["platform"] != post_platform[pid] or rec["platform"] != user_platform[uid]:
                    platform_mismatches += 1
                    if platform_mismatches <= 5:
                        errors.append(f"comment[{n_comments}] platform mismatch")
            if "reply_to_id" in rec:
                rid = rec["reply_to_id"]
                if rid not in comment_meta:
                    reply_violations += 1
                    if reply_violations <= 5:
                        errors.append(f"comment[{n_comments}] orphan reply_to_id: {rid}")
                else:
                    parent_post, parent_ts = comment_meta[rid]
                    if parent_post != pid or cts < parent_ts:
                        reply_violations += 1
                        if reply_violations <= 5:
                            errors.append(f"comment[{n_comments}] invalid reply parent/timestamp")
            comment_meta[cid] = (pid, cts)
        counts["comments"] = n_comments

        # Reactions & Shares
        for label, fname, id_key, validator in (
            ("reaction", "reactions.jsonl", "reaction_id", reaction_val),
            ("share", "shares.jsonl", "share_id", share_val),
        ):
            seen_ids: set[str] = set()
            n_rows = 0
            for rec in _iter_jsonl(output_dir / fname):
                n_rows += 1
                err = next(validator.iter_errors(rec), None)
                if err:
                    errors.append(f"{label}[{n_rows}]: {err.message}")
                rid = rec[id_key]
                if rid in seen_ids:
                    errors.append(f"{label} duplicate id: {rid}")
                seen_ids.add(rid)
                rts = _parse_utc(rec["created_at"])
                pid, uid = rec["post_id"], rec["user_id"]
                if pid not in post_ts or uid not in user_created:
                    fk_violations += 1
                    if fk_violations <= 5:
                        errors.append(f"{label}[{n_rows}] orphan post_id/user_id")
                else:
                    if rts < post_ts[pid] or rts < user_created[uid]:
                        time_violations += 1
                        if time_violations <= 5:
                            errors.append(f"{label}[{n_rows}] created_at < post/user")
                    if rec["platform"] != post_platform[pid] or rec["platform"] != user_platform[uid]:
                        platform_mismatches += 1
                        if platform_mismatches <= 5:
                            errors.append(f"{label}[{n_rows}] platform mismatch")
            counts[f"{label}s"] = n_rows

    return {
        "valid": len(errors) == 0,
        "counts": counts,
        "fk_violations": fk_violations,
        "time_violations": time_violations,
        "platform_mismatches": platform_mismatches,
        "reply_violations": reply_violations,
        "error_count": len(errors),
        "sample_errors": errors[:10],
    }
