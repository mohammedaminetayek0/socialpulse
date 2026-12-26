"""Tests unitaires et de conformité SOC-4 pour les interactions SOC-8."""

from __future__ import annotations

import json
from pathlib import Path

from generator.main import run_generation

SERVICE_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = SERVICE_ROOT.parent.parent
CONFIG_PATH = SERVICE_ROOT / "config.yaml"
CONTRACTS_DIR = REPO_ROOT / "contracts"


def test_interactions_conform_to_all_six_soc4_schemas(tmp_path: Path) -> None:
    out_dir = tmp_path / "soc8_full"
    manifest = run_generation(
        profile=None,
        users_override=200,
        posts_override=600,
        seed_override=77,
        output_dir=out_dir,
        config_path=CONFIG_PATH,
        contracts_dir=CONTRACTS_DIR,
        do_validate=True,
        include_interactions=True,
    )
    val = manifest["validation"]
    assert val["valid"] is True
    assert val["fk_violations"] == 0
    assert val["time_violations"] == 0
    assert val["platform_mismatches"] == 0
    assert val["reply_violations"] == 0
    assert val["counts"]["comments"] > 0
    assert val["counts"]["reactions"] > 0
    assert val["counts"]["shares"] > 0

    assert manifest["stats"]["comments"]["replies"] > 0
    assert set(manifest["stats"]["reactions"]["by_type"]).issubset(
        {"like", "love", "haha", "wow", "sad", "angry"}
    )
    assert set(manifest["stats"]["shares"]["by_channel"]) == {
        "feed", "story", "direct", "external"
    }


def test_interactions_are_deterministic_with_same_seed(tmp_path: Path) -> None:
    out1 = tmp_path / "r1"
    out2 = tmp_path / "r2"
    kwargs = dict(
        profile=None,
        users_override=80,
        posts_override=200,
        seed_override=42,
        config_path=CONFIG_PATH,
        contracts_dir=CONTRACTS_DIR,
        do_validate=False,
        include_interactions=True,
    )
    run_generation(output_dir=out1, **kwargs)
    run_generation(output_dir=out2, **kwargs)

    for fname in ("comments.jsonl", "reactions.jsonl", "shares.jsonl"):
        assert (out1 / fname).read_text(encoding="utf-8") == (out2 / fname).read_text(encoding="utf-8")


def test_viral_posts_generate_more_engagement_than_normal(tmp_path: Path) -> None:
    out_dir = tmp_path / "viral_check"
    run_generation(
        profile=None,
        users_override=200,
        posts_override=1200,
        seed_override=2027,
        output_dir=out_dir,
        config_path=CONFIG_PATH,
        contracts_dir=CONTRACTS_DIR,
        do_validate=False,
        include_interactions=True,
    )
    viral_posts = set()
    normal_posts = set()
    for line in (out_dir / "posts.jsonl").read_text(encoding="utf-8").splitlines():
        p = json.loads(line)
        (viral_posts if p["is_viral_event"] else normal_posts).add(p["post_id"])

    react_counts = {pid: 0 for pid in viral_posts | normal_posts}
    for line in (out_dir / "reactions.jsonl").read_text(encoding="utf-8").splitlines():
        r = json.loads(line)
        react_counts[r["post_id"]] += 1

    avg_viral = sum(react_counts[p] for p in viral_posts) / len(viral_posts)
    avg_normal = sum(react_counts[p] for p in normal_posts) / len(normal_posts)
    assert avg_viral > avg_normal * 3.0
