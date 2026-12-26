"""Point d'entrée CLI — Générateurs synthétiques SocialPulse (SOC-6 & SOC-8).

Exemples :
  python -m generator.main --profile dev --validate
  python -m generator.main --profile p10 --seed 42 --validate
  python -m generator.main --users 500 --posts 2500 --skip-interactions --validate
"""

from __future__ import annotations

import argparse
import json
import random
import time
from collections import Counter
from pathlib import Path
from typing import Any

import yaml
from faker import Faker

from .generate_interactions import generate_interactions
from .generate_posts import iter_posts
from .generate_users import generate_hashtags, generate_users
from .validate import validate_dataset

SERVICE_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = SERVICE_ROOT.parent.parent


def write_jsonl(path: Path, records) -> int:
    count = 0
    with path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
            count += 1
    return count


def compute_stats(
    users: list[dict[str, Any]],
    posts_path: Path,
    comments_path: Path | None = None,
    reactions_path: Path | None = None,
    shares_path: Path | None = None,
) -> dict[str, Any]:
    followers = sorted(u["followers_cnt"] for u in users)
    top10_idx = max(1, int(len(followers) * 0.10))
    total_followers = sum(followers) or 1
    top10_share = sum(followers[-top10_idx:]) / total_followers

    user_platforms = Counter(u["platform"] for u in users)
    account_types = Counter(u["account_type"] for u in users)
    verified_cnt = sum(1 for u in users if u["verified"])

    post_platforms: Counter[str] = Counter()
    langs: Counter[str] = Counter()
    sentiments: Counter[str] = Counter()
    viral_cnt = 0
    total_posts = 0
    with posts_path.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            rec = json.loads(line)
            total_posts += 1
            post_platforms[rec["platform"]] += 1
            langs[rec["lang"]] += 1
            sentiments[rec["sentiment_truth"]] += 1
            if rec["is_viral_event"]:
                viral_cnt += 1

    stats: dict[str, Any] = {
        "users": {
            "total": len(users),
            "by_platform": dict(user_platforms),
            "by_account_type": dict(account_types),
            "verified_count": verified_cnt,
            "followers_min": followers[0] if followers else 0,
            "followers_median": followers[len(followers) // 2] if followers else 0,
            "followers_max": followers[-1] if followers else 0,
            "top_10pct_followers_share": round(top10_share, 4),
        },
        "posts": {
            "total": total_posts,
            "by_platform": dict(post_platforms),
            "by_lang": dict(langs),
            "by_sentiment_truth": dict(sentiments),
            "viral_count": viral_cnt,
            "viral_rate": round(viral_cnt / total_posts, 4) if total_posts else 0.0,
        },
    }

    if comments_path and comments_path.exists():
        c_total = 0
        c_replies = 0
        with comments_path.open("r", encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                c_total += 1
                if "reply_to_id" in json.loads(line):
                    c_replies += 1
        stats["comments"] = {
            "total": c_total,
            "replies": c_replies,
            "reply_rate": round(c_replies / c_total, 4) if c_total else 0.0,
        }

    if reactions_path and reactions_path.exists():
        r_types: Counter[str] = Counter()
        with reactions_path.open("r", encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                r_types[json.loads(line)["reaction_type"]] += 1
        stats["reactions"] = {
            "total": sum(r_types.values()),
            "by_type": dict(r_types),
        }

    if shares_path and shares_path.exists():
        s_ch: Counter[str] = Counter()
        with shares_path.open("r", encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                s_ch[json.loads(line)["target_channel"]] += 1
        stats["shares"] = {
            "total": sum(s_ch.values()),
            "by_channel": dict(s_ch),
        }

    return stats


def run_generation(
    profile: str | None,
    users_override: int | None,
    posts_override: int | None,
    seed_override: int | None,
    output_dir: Path,
    config_path: Path,
    contracts_dir: Path,
    do_validate: bool,
    include_interactions: bool = True,
) -> dict[str, Any]:
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    seed = seed_override if seed_override is not None else int(config["seed"])

    if profile is not None:
        if profile not in config["profiles"]:
            raise ValueError(f"Profil inconnu '{profile}'. Choix : {list(config['profiles'])}")
        n_users = int(config["profiles"][profile]["users"])
        n_posts = int(config["profiles"][profile]["posts"])
    else:
        n_users = int(config["profiles"]["dev"]["users"])
        n_posts = int(config["profiles"]["dev"]["posts"])

    if users_override is not None:
        n_users = users_override
    if posts_override is not None:
        n_posts = posts_override

    output_dir.mkdir(parents=True, exist_ok=True)

    rng = random.Random(seed)
    Faker.seed(seed)
    faker_fr = Faker("fr_FR")
    faker_fr.seed_instance(seed)
    faker_en = Faker("en_US")
    faker_en.seed_instance(seed + 1)

    t0 = time.perf_counter()
    hashtags = generate_hashtags(rng)
    write_jsonl(output_dir / "hashtags.jsonl", hashtags)

    users = generate_users(n_users, config, rng, faker_fr, faker_en)
    write_jsonl(output_dir / "users.jsonl", users)

    posts_path = output_dir / "posts.jsonl"
    write_jsonl(posts_path, iter_posts(n_posts, users, hashtags, config, rng))

    files = ["hashtags.jsonl", "users.jsonl", "posts.jsonl"]
    comments_path: Path | None = None
    reactions_path: Path | None = None
    shares_path: Path | None = None
    inter_summary: dict[str, Any] | None = None

    if include_interactions:
        comments_path = output_dir / "comments.jsonl"
        reactions_path = output_dir / "reactions.jsonl"
        shares_path = output_dir / "shares.jsonl"
        inter_summary = generate_interactions(
            users=users,
            posts_path=posts_path,
            comments_path=comments_path,
            reactions_path=reactions_path,
            shares_path=shares_path,
            config=config,
            rng=rng,
        )
        files.extend(["comments.jsonl", "reactions.jsonl", "shares.jsonl"])

    elapsed_s = round(time.perf_counter() - t0, 3)
    total_events = len(hashtags) + len(users) + n_posts + (inter_summary["interactions_total"] if inter_summary else 0)

    manifest: dict[str, Any] = {
        "task": "SOC-6+SOC-8" if include_interactions else "SOC-6",
        "profile": profile or "custom",
        "seed": seed,
        "elapsed_seconds": elapsed_s,
        "total_records": total_events,
        "throughput_records_per_sec": round(total_events / elapsed_s, 1) if elapsed_s > 0 else None,
        "output_dir": str(output_dir),
        "files": files,
        "stats": compute_stats(users, posts_path, comments_path, reactions_path, shares_path),
    }

    if do_validate:
        manifest["validation"] = validate_dataset(
            output_dir, contracts_dir, include_interactions=include_interactions
        )

    (output_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return manifest


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Générateurs synthétiques SocialPulse (SOC-6 & SOC-8)")
    parser.add_argument("--profile", choices=["dev", "p10", "p50", "p100"], default="dev")
    parser.add_argument("--users", type=int, default=None, help="Surcharge du nombre d'utilisateurs")
    parser.add_argument("--posts", type=int, default=None, help="Surcharge du nombre de publications")
    parser.add_argument("--seed", type=int, default=None, help="Graine aléatoire pour reproductibilité")
    parser.add_argument("--skip-interactions", action="store_true", help="Génère uniquement hashtags, users et posts")
    parser.add_argument("--config", type=Path, default=SERVICE_ROOT / "config.yaml")
    parser.add_argument("--contracts-dir", type=Path, default=REPO_ROOT / "contracts")
    parser.add_argument("--output-dir", type=Path, default=None)
    parser.add_argument("--validate", action="store_true", help="Valide les JSONL contre les schémas SOC-4")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    out_dir = args.output_dir or (REPO_ROOT / "data" / "generated" / args.profile)
    manifest = run_generation(
        profile=args.profile,
        users_override=args.users,
        posts_override=args.posts,
        seed_override=args.seed,
        output_dir=out_dir,
        config_path=args.config,
        contracts_dir=args.contracts_dir,
        do_validate=args.validate,
        include_interactions=not args.skip_interactions,
    )
    print(json.dumps(manifest, indent=2, ensure_ascii=False))
    if args.validate and not manifest["validation"]["valid"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
