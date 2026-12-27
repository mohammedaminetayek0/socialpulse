"""SOC-9 : jeu de test annoté équilibré, extrait des posts synthétiques (SOC-6).
Usage (depuis la racine du dépôt) : python services/nlp-service/build_testset.py
"""
import collections, csv, json, pathlib, random, re
from jsonschema import Draft202012Validator, FormatChecker

N_PER_CELL, SEED = 100, 42
posts = [json.loads(l) for l in open("data/generated/dev/posts.jsonl", encoding="utf-8")]
checker = Draft202012Validator(json.load(open("contracts/post.schema.json", encoding="utf-8")), format_checker=FormatChecker())
random.Random(SEED).shuffle(posts)

cells, seen = collections.defaultdict(list), set()
for p in posts:
    base = " ".join(re.sub(r"#\S+", "", p["content_text"]).split())  # doublons hors hashtags
    if base not in seen:
        seen.add(base)
        cells[p["lang"], p["sentiment_truth"]].append(p)

out = []
for key in sorted(cells):
    print(key, "textes distincts disponibles :", len(cells[key]))
    out += cells[key][:N_PER_CELL]
for p in out:
    checker.validate(p)

d = pathlib.Path("services/nlp-service/testset_annote")
with open(d / "testset.jsonl", "w", encoding="utf-8") as f:
    f.writelines(json.dumps(p, ensure_ascii=False) + "\n" for p in out)
with open(d / "testset.csv", "w", encoding="utf-8-sig", newline="") as f:
    w = csv.DictWriter(f, ["post_id", "platform", "lang", "content_text", "sentiment_truth"], extrasaction="ignore")
    w.writeheader()
    w.writerows(out)
print("total :", len(out), dict(collections.Counter(f"{p['lang']}/{p['sentiment_truth']}" for p in out)))
