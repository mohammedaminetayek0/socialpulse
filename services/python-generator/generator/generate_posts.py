"""Générateur synthétique reproductible pour Post (SOC-6).

Respecte strictement contracts/post.schema.json et les règles métier :
  - user_id référence un utilisateur existant ;
  - post.platform == user.platform (cohérence de partitionnement) ;
  - post.timestamp >= user.created_at (cohérence temporelle) ;
  - hashtags sans '#', uniques, cohérents avec content_text ;
  - loi de Pareto sur l'activité des auteurs et la popularité des hashtags ;
  - pics temporels viraux paramétrables via config.yaml.
"""

from __future__ import annotations

import math
import random
from datetime import datetime, timezone
from typing import Any, Iterator

from .catalog import TEMPLATES, TOPICS_EN, TOPICS_FR, VIRAL_PREFIX_EN, VIRAL_PREFIX_FR
from .generate_users import deterministic_uuid, format_utc, parse_utc, weighted_choice


def _build_pareto_cdf(n: int, alpha: float, rng: random.Random) -> tuple[list[float], float]:
    """Construit des poids cumulés de queue lourde (Pareto) pour tirage O(log n)."""
    weights = [1.0 / ((i + 1) ** (1.0 / alpha)) for i in range(n)]
    rng.shuffle(weights)
    cdf: list[float] = []
    acc = 0.0
    for w in weights:
        acc += w
        cdf.append(acc)
    return cdf, acc


def _pick_index(cdf: list[float], total: float, rng: random.Random) -> int:
    """Sélection dichotomique dans une table cumulative."""
    target = rng.random() * total
    lo, hi = 0, len(cdf) - 1
    while lo < hi:
        mid = (lo + hi) // 2
        if cdf[mid] < target:
            lo = mid + 1
        else:
            hi = mid
    return lo


def iter_posts(
    count: int,
    users: list[dict[str, Any]],
    hashtags: list[dict[str, Any]],
    config: dict[str, Any],
    rng: random.Random,
) -> Iterator[dict[str, Any]]:
    """Itérateur mémoire-efficace générant `count` publications conformes SOC-4."""
    if not users:
        raise ValueError("La liste d'utilisateurs ne peut pas être vide.")
    if not hashtags:
        raise ValueError("Le référentiel hashtags ne peut pas être vide.")

    lang_w: dict[str, float] = config["languages"]
    sent_w: dict[str, float] = config["sentiment_distribution"]
    author_alpha = float(config["pareto"]["author_activity_alpha"])
    tag_alpha = float(config["pareto"]["hashtag_alpha"])

    viral_rate = float(config["viral"]["post_rate"])
    burst_windows = [
        {
            "hashtags": list(b["hashtags"]),
            "center_epoch": int(parse_utc(b["center"]).timestamp()),
            "spread_sec": int(float(b["spread_hours"]) * 3600),
        }
        for b in config["viral"]["burst_windows"]
    ]

    posts_start = int(parse_utc(config["time_window"]["posts_start"]).timestamp())
    posts_end = int(parse_utc(config["time_window"]["posts_end"]).timestamp())

    # Pré-calcul compact des méta-données utilisateurs pour débit élevé (1M posts)
    user_ids = [u["user_id"] for u in users]
    user_platforms = [u["platform"] for u in users]
    user_created = [int(parse_utc(u["created_at"]).timestamp()) for u in users]
    tag_names = [h["tag_name"] for h in hashtags]

    author_cdf, author_total = _build_pareto_cdf(len(users), author_alpha, rng)
    tag_cdf, tag_total = _build_pareto_cdf(len(hashtags), tag_alpha, rng)

    for _ in range(count):
        uidx = _pick_index(author_cdf, author_total, rng)
        user_id = user_ids[uidx]
        platform = user_platforms[uidx]
        min_epoch = max(posts_start, user_created[uidx])

        is_viral = bool(burst_windows) and (rng.random() < viral_rate)
        selected_tags: list[str] = []
        seen: set[str] = set()

        if is_viral:
            burst = rng.choice(burst_windows)
            # Distribution gaussienne autour du pic viral
            offset = int(rng.gauss(0.0, burst["spread_sec"] / 2.5))
            ts_epoch = max(min_epoch, min(posts_end, burst["center_epoch"] + offset))
            # Inclut 1 à 2 hashtags de l'événement viral
            k_burst = min(len(burst["hashtags"]), rng.randint(1, 2))
            for t in rng.sample(burst["hashtags"], k=k_burst):
                if t not in seen:
                    seen.add(t)
                    selected_tags.append(t)
        else:
            ts_epoch = rng.randint(min_epoch, posts_end)

        target_n_tags = rng.randint(1, 3)
        attempts = 0
        while len(selected_tags) < target_n_tags and attempts < 8:
            t = tag_names[_pick_index(tag_cdf, tag_total, rng)]
            attempts += 1
            if t not in seen:
                seen.add(t)
                selected_tags.append(t)

        lang = weighted_choice(rng, lang_w)
        sentiment = weighted_choice(rng, sent_w)
        topic = rng.choice(TOPICS_FR if lang == "fr" else TOPICS_EN)
        template = rng.choice(TEMPLATES[lang][sentiment])
        tags_str = " ".join(f"#{t}" for t in selected_tags)
        content_text = template.format(topic=topic, tags=tags_str).strip()

        if is_viral:
            prefix = rng.choice(VIRAL_PREFIX_FR if lang == "fr" else VIRAL_PREFIX_EN)
            content_text = f"{prefix} {content_text}"

        # Garantit une borne finie même si math.isnan (par sécurité)
        if not math.isfinite(ts_epoch):
            ts_epoch = posts_end

        yield {
            "post_id": deterministic_uuid(rng),
            "user_id": user_id,
            "platform": platform,
            "content_text": content_text,
            "lang": lang,
            "timestamp": format_utc(datetime.fromtimestamp(ts_epoch, tz=timezone.utc)),
            "is_viral_event": is_viral,
            "hashtags": selected_tags,
            "sentiment_truth": sentiment,
        }
