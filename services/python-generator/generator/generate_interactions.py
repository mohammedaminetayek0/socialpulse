"""Générateurs synthétiques reproductibles pour Comment, Reaction et Share (SOC-8).

Respecte strictement contracts/{comment,reaction,share}.schema.json (SOC-4) :
  - post_id référence une publication existante ;
  - user_id référence un utilisateur existant sur la même plateforme ;
  - created_at >= max(post.timestamp, user.created_at), format UTC terminé par 'Z' ;
  - reply_to_id (optionnel, omis si absent) référence un commentaire parent antérieur
    du même post ;
  - intensité corrélée à is_viral_event et à la portée (followers_cnt) de l'auteur ;
  - type de réaction corrélé à sentiment_truth du post.
"""

from __future__ import annotations

import json
import math
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .catalog import COMMENT_TEMPLATES, REPLY_TEMPLATES
from .generate_users import deterministic_uuid, format_utc, parse_utc, weighted_choice


def _sample_poisson(rng: random.Random, lam: float, cap: int = 120) -> int:
    """Échantillonnage de Poisson déterministe (Knuth pour petit lam, normal sinon)."""
    if lam <= 0.0:
        return 0
    if lam < 25.0:
        limit = math.exp(-lam)
        k = 0
        p = 1.0
        while p > limit and k < cap:
            k += 1
            p *= rng.random()
        return max(0, k - 1)
    return int(min(cap, max(0, round(rng.gauss(lam, math.sqrt(lam))))))


def _sample_delay_seconds(rng: random.Random, max_delay_sec: int) -> int:
    """Délai décroissant exponentiellement (majorité des interactions dans les premières heures)."""
    # Moyenne ~1/5 de la fenêtre max
    raw = int(rng.expovariate(5.0 / max(1, max_delay_sec)))
    return max(1, min(max_delay_sec, raw))


def _pick_actor(
    rng: random.Random,
    platform_users: list[tuple[str, int]],
    fallback_users: list[tuple[str, int]],
) -> tuple[str, int]:
    """Choisit un utilisateur existant de la même plateforme."""
    pool = platform_users if platform_users else fallback_users
    return pool[rng.randrange(len(pool))]


def generate_interactions(
    users: list[dict[str, Any]],
    posts_path: Path,
    comments_path: Path,
    reactions_path: Path,
    shares_path: Path,
    config: dict[str, Any],
    rng: random.Random,
) -> dict[str, Any]:
    """Génère en streaming comments.jsonl, reactions.jsonl et shares.jsonl."""
    icfg = config["interactions"]
    reply_rate = float(icfg["reply_rate"])
    max_delay_sec = int(float(icfg["max_delay_hours"]) * 3600)
    avg_cfg = icfg["avg_per_post"]
    react_weights = icfg["reaction_weights_by_sentiment"]
    share_weights = icfg["share_channel_weights"]

    # Index utilisateurs par plateforme : (user_id, created_epoch)
    users_by_platform: dict[str, list[tuple[str, int]]] = {}
    all_users: list[tuple[str, int]] = []
    followers_by_user: dict[str, int] = {}
    for u in users:
        entry = (u["user_id"], int(parse_utc(u["created_at"]).timestamp()))
        users_by_platform.setdefault(u["platform"], []).append(entry)
        all_users.append(entry)
        followers_by_user[u["user_id"]] = int(u["followers_cnt"])

    n_comments = 0
    n_replies = 0
    n_reactions = 0
    n_shares = 0

    with (
        posts_path.open("r", encoding="utf-8") as fp_posts,
        comments_path.open("w", encoding="utf-8") as fp_comments,
        reactions_path.open("w", encoding="utf-8") as fp_reactions,
        shares_path.open("w", encoding="utf-8") as fp_shares,
    ):
        for line in fp_posts:
            line = line.strip()
            if not line:
                continue
            post = json.loads(line)
            post_id = post["post_id"]
            platform = post["platform"]
            lang = post["lang"]
            sentiment = post["sentiment_truth"]
            is_viral = bool(post["is_viral_event"])
            post_epoch = int(parse_utc(post["timestamp"]).timestamp())

            # Multiplicateur réaliste lié à la popularité de l'auteur (log10)
            author_followers = followers_by_user.get(post["user_id"], 50)
            pop_mult = max(0.6, min(2.2, 0.55 + 0.28 * math.log10(author_followers + 10)))

            mode = "viral" if is_viral else "normal"
            c_count = _sample_poisson(rng, float(avg_cfg["comments"][mode]) * pop_mult, cap=40)
            r_count = _sample_poisson(rng, float(avg_cfg["reactions"][mode]) * pop_mult, cap=120)
            s_count = _sample_poisson(rng, float(avg_cfg["shares"][mode]) * pop_mult, cap=45)

            pool = users_by_platform.get(platform, [])

            # --- Comments (+ fils de discussion reply_to_id) ---
            post_comments: list[tuple[str, int]] = []
            for _ in range(c_count):
                actor_id, actor_created = _pick_actor(rng, pool, all_users)
                base_epoch = max(post_epoch, actor_created)
                comment_id = deterministic_uuid(rng)

                is_reply = bool(post_comments) and (rng.random() < reply_rate)
                if is_reply:
                    parent_id, parent_epoch = rng.choice(post_comments)
                    c_epoch = max(base_epoch, parent_epoch) + _sample_delay_seconds(rng, max(3600, max_delay_sec // 3))
                    text = rng.choice(REPLY_TEMPLATES[lang])
                    rec: dict[str, Any] = {
                        "comment_id": comment_id,
                        "post_id": post_id,
                        "user_id": actor_id,
                        "platform": platform,
                        "text": text,
                        "created_at": format_utc(datetime.fromtimestamp(c_epoch, tz=timezone.utc)),
                        "reply_to_id": parent_id,
                    }
                    n_replies += 1
                else:
                    c_epoch = base_epoch + _sample_delay_seconds(rng, max_delay_sec)
                    text = rng.choice(COMMENT_TEMPLATES[lang][sentiment])
                    rec = {
                        "comment_id": comment_id,
                        "post_id": post_id,
                        "user_id": actor_id,
                        "platform": platform,
                        "text": text,
                        "created_at": format_utc(datetime.fromtimestamp(c_epoch, tz=timezone.utc)),
                    }

                post_comments.append((comment_id, c_epoch))
                fp_comments.write(json.dumps(rec, ensure_ascii=False) + "\n")
                n_comments += 1

            # --- Reactions ---
            r_w = react_weights[sentiment]
            for _ in range(r_count):
                actor_id, actor_created = _pick_actor(rng, pool, all_users)
                r_epoch = max(post_epoch, actor_created) + _sample_delay_seconds(rng, max_delay_sec)
                rec = {
                    "reaction_id": deterministic_uuid(rng),
                    "post_id": post_id,
                    "user_id": actor_id,
                    "platform": platform,
                    "reaction_type": weighted_choice(rng, r_w),
                    "created_at": format_utc(datetime.fromtimestamp(r_epoch, tz=timezone.utc)),
                }
                fp_reactions.write(json.dumps(rec, ensure_ascii=False) + "\n")
                n_reactions += 1

            # --- Shares ---
            for _ in range(s_count):
                actor_id, actor_created = _pick_actor(rng, pool, all_users)
                s_epoch = max(post_epoch, actor_created) + _sample_delay_seconds(rng, max_delay_sec)
                rec = {
                    "share_id": deterministic_uuid(rng),
                    "post_id": post_id,
                    "user_id": actor_id,
                    "platform": platform,
                    "target_channel": weighted_choice(rng, share_weights),
                    "created_at": format_utc(datetime.fromtimestamp(s_epoch, tz=timezone.utc)),
                }
                fp_shares.write(json.dumps(rec, ensure_ascii=False) + "\n")
                n_shares += 1

    return {
        "comments_total": n_comments,
        "replies_total": n_replies,
        "reactions_total": n_reactions,
        "shares_total": n_shares,
        "interactions_total": n_comments + n_reactions + n_shares,
    }
