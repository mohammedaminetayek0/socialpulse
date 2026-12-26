"""Point d'entrée CLI — Générateurs synthétiques SocialPulse (SOC-6).

Exemples :
  python -m generator.main --profile dev --validate
  python -m generator.main --profile p10 --seed 42
  python -m generator.main --users 500 --posts 2500 --output-dir ./data/custom --validate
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


def compute_stats(users: list[dict[str, Any]], posts_path: Path) -> dict[str, Any]:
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

    return {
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


def run_generation(
    profile: str | None,
    users_override: int | None,
    posts_override: int | None,
    seed_override: int | None,
    output_dir: Path,
    config_path: Path,
    contracts_dir: Path,
    do_validate: bool,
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
    hashtags_path = output_dir / "hashtags.jsonl"
    write_jsonl(hashtags_path, hashtags)

    users = generate_users(n_users, config, rng, faker_fr, faker_en)
    users_path = output_dir / "users.jsonl"
    write_jsonl(users_path, users)

    posts_path = output_dir / "posts.jsonl"
    write_jsonl(posts_path, iter_posts(n_posts, users, hashtags, config, rng))
    elapsed_s = round(time.perf_counter() - t0, 3)

    manifest: dict[str, Any] = {
        "task": "SOC-6",
        "profile": profile or "custom",
        "seed": seed,
        "elapsed_seconds": elapsed_s,
        "throughput_posts_per_sec": round(n_posts / elapsed_s, 1) if elapsed_s > 0 else None,
        "output_dir": str(output_dir),
        "files": ["hashtags.jsonl", "users.jsonl", "posts.jsonl"],
        "stats": compute_stats(users, posts_path),
    }

    if do_validate:
        manifest["validation"] = validate_dataset(output_dir, contracts_dir)

    manifest_path = output_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return manifest


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Générateurs synthétiques SocialPulse (SOC-6)")
    parser.add_argument("--profile", choices=["dev", "p10", "p50", "p100"], default="dev")
    parser.add_argument("--users", type=int, default=None, help="Surcharge du nombre d'utilisateurs")
    parser.add_argument("--posts", type=int, default=None, help="Surcharge du nombre de publications")
    parser.add_argument("--seed", type=int, default=None, help="Graine aléatoire pour reproductibilité")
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
    )
    print(json.dumps(manifest, indent=2, ensure_ascii=False))
    if args.validate and not manifest["validation"]["valid"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
