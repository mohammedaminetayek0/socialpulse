"""Tests unitaires et de conformité SOC-4 pour les générateurs SOC-6."""

from __future__ import annotations

import json
from pathlib import Path

from generator.main import run_generation

SERVICE_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = SERVICE_ROOT.parent.parent
CONFIG_PATH = SERVICE_ROOT / "config.yaml"
CONTRACTS_DIR = REPO_ROOT / "contracts"


def test_dev_generation_conforms_to_soc4_schemas(tmp_path: Path) -> None:
    out_dir = tmp_path / "run_a"
    manifest = run_generation(
        profile=None,
        users_override=200,
        posts_override=1000,
        seed_override=123,
        output_dir=out_dir,
        config_path=CONFIG_PATH,
        contracts_dir=CONTRACTS_DIR,
        do_validate=True,
    )
    assert manifest["validation"]["valid"] is True
    assert manifest["validation"]["fk_violations"] == 0
    assert manifest["validation"]["time_violations"] == 0
    assert manifest["validation"]["platform_mismatches"] == 0
    assert manifest["validation"]["counts"]["users"] == 200
    assert manifest["validation"]["counts"]["posts"] == 1000
    assert manifest["validation"]["counts"]["hashtags"] >= 30

    # Couverture des 4 plateformes et des 3 polarités NLP
    assert set(manifest["stats"]["users"]["by_platform"]) == {"x", "instagram", "tiktok", "reddit"}
    assert set(manifest["stats"]["posts"]["by_sentiment_truth"]) == {"positive", "neutral", "negative"}
    assert set(manifest["stats"]["posts"]["by_lang"]) == {"fr", "en"}
    # Queue lourde Pareto : le top 10 % concentre nettement plus de 10 % des abonnés
    assert manifest["stats"]["users"]["top_10pct_followers_share"] > 0.30
    # Présence d'événements viraux
    assert manifest["stats"]["posts"]["viral_count"] > 0


def test_reproducibility_same_seed(tmp_path: Path) -> None:
    out1 = tmp_path / "seed1"
    out2 = tmp_path / "seed2"
    kwargs = dict(
        profile=None,
        users_override=80,
        posts_override=300,
        seed_override=42,
        config_path=CONFIG_PATH,
        contracts_dir=CONTRACTS_DIR,
        do_validate=False,
    )
    run_generation(output_dir=out1, **kwargs)
    run_generation(output_dir=out2, **kwargs)

    for fname in ("hashtags.jsonl", "users.jsonl", "posts.jsonl"):
        assert (out1 / fname).read_text(encoding="utf-8") == (out2 / fname).read_text(encoding="utf-8")


def test_hashtags_have_no_hash_prefix_and_match_content(tmp_path: Path) -> None:
    out = tmp_path / "tags"
    run_generation(
        profile=None,
        users_override=50,
        posts_override=200,
        seed_override=99,
        output_dir=out,
        config_path=CONFIG_PATH,
        contracts_dir=CONTRACTS_DIR,
        do_validate=True,
    )
    for line in (out / "posts.jsonl").read_text(encoding="utf-8").splitlines():
        post = json.loads(line)
        assert post["timestamp"].endswith("Z")
        for tag in post["hashtags"]:
            assert not tag.startswith("#")
            assert " " not in tag
            assert f"#{tag}" in post["content_text"]
