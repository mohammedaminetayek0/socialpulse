"""Générateurs synthétiques reproductibles pour Hashtag et User (SOC-6)."""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timezone
from typing import Any

from faker import Faker

from .catalog import HASHTAGS_CATALOG, LOCATIONS


def deterministic_uuid(rng: random.Random) -> str:
    """Génère un UUID v4 déterministe à partir du RNG fourni."""
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def parse_utc(ts: str) -> datetime:
    """Parse un horodatage ISO-8601 UTC terminé par 'Z'."""
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)


def format_utc(dt: datetime) -> str:
    """Formate un datetime en ISO-8601 UTC terminé par 'Z' (contrat SOC-4)."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def weighted_choice(rng: random.Random, weights: dict[str, float]) -> str:
    """Tirage pondéré déterministe depuis un dict {clé: poids}."""
    keys = list(weights.keys())
    vals = list(weights.values())
    return rng.choices(keys, weights=vals, k=1)[0]


def generate_hashtags(rng: random.Random) -> list[dict[str, Any]]:
    """Construit le référentiel hashtags conforme à contracts/hashtag.schema.json."""
    items: list[dict[str, Any]] = []
    for tag_name, category_label, viral_burst_flag in HASHTAGS_CATALOG:
        items.append(
            {
                "hashtag_id": deterministic_uuid(rng),
                "tag_name": tag_name,
                "category_label": category_label,
                "viral_burst_flag": viral_burst_flag,
            }
        )
    return items


def _sample_followers(rng: random.Random, account_type: str, alpha: float) -> int:
    """Échantillonne un nombre d'abonnés suivant une loi de Pareto réaliste."""
    raw = rng.paretovariate(alpha)
    if account_type == "brand":
        base = 2500
        cap = 5_000_000
    elif account_type == "creator":
        base = 1200
        cap = 2_500_000
    else:
        base = 45
        cap = 250_000
    return int(min(cap, max(0, round((raw - 1.0) * base + rng.randint(5, 80)))))


def _is_verified(rng: random.Random, account_type: str, followers_cnt: int) -> bool:
    """Corrélation réaliste entre badge vérifié, type de compte et portée."""
    if account_type == "brand":
        return followers_cnt >= 25_000 or rng.random() < 0.35
    if account_type == "creator":
        return followers_cnt >= 50_000 or rng.random() < 0.12
    return followers_cnt >= 100_000 and rng.random() < 0.20


def generate_users(
    count: int,
    config: dict[str, Any],
    rng: random.Random,
    faker_fr: Faker,
    faker_en: Faker,
) -> list[dict[str, Any]]:
    """Génère `count` profils conformes à contracts/user.schema.json."""
    platforms_w: dict[str, float] = config["platforms"]
    account_types_w: dict[str, float] = config["account_types"]
    alpha = float(config["pareto"]["followers_alpha"])

    loc_items = [item[0] for item in LOCATIONS]
    loc_weights = [item[1] for item in LOCATIONS]

    start_epoch = int(parse_utc(config["time_window"]["users_created_start"]).timestamp())
    end_epoch = int(parse_utc(config["time_window"]["users_created_end"]).timestamp())

    users: list[dict[str, Any]] = []
    for idx in range(count):
        platform = weighted_choice(rng, platforms_w)
        account_type = weighted_choice(rng, account_types_w)
        loc = rng.choices(loc_items, weights=loc_weights, k=1)[0]

        fk = faker_fr if loc["country"] in {"Maroc", "France", "Belgique", "Canada"} else faker_en
        raw_user = fk.user_name()
        username = f"{raw_user}_{idx}" if len(raw_user) < 4 else f"{raw_user}{rng.randint(1, 999)}"
        if not username.strip():
            username = f"user_{idx}"

        followers_cnt = _sample_followers(rng, account_type, alpha)
        verified = _is_verified(rng, account_type, followers_cnt)
        created_epoch = rng.randint(start_epoch, end_epoch)
        created_at = format_utc(datetime.fromtimestamp(created_epoch, tz=timezone.utc))

        users.append(
            {
                "user_id": deterministic_uuid(rng),
                "platform": platform,
                "username": username,
                "location": {
                    "country": loc["country"],
                    "region": loc["region"],
                    "city": loc["city"],
                    "timezone": loc["timezone"],
                },
                "followers_cnt": followers_cnt,
                "account_type": account_type,
                "verified": verified,
                "created_at": created_at,
            }
        )
    return users
