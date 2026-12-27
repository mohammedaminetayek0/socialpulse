"""SOC-9 : teste l'environnement NLP et évalue le modèle sur le jeu annoté."""
import pandas as pd
from sklearn.metrics import classification_report, confusion_matrix
from transformers import pipeline

LABELS = ["negative", "neutral", "positive"]
df = pd.read_csv("services/nlp-service/testset_annote/testset.csv", encoding="utf-8-sig")
clf = pipeline("text-classification", model="cardiffnlp/twitter-xlm-roberta-base-sentiment")
df["prediction"] = [r["label"].lower() for r in clf(df["content_text"].tolist(), batch_size=16, truncation=True, max_length=128)]
for lang, g in [("global", df)] + list(df.groupby("lang")):
    print(f"\n=== {lang} ===")
    print(classification_report(g["sentiment_truth"], g["prediction"], labels=LABELS, digits=3))
    print(confusion_matrix(g["sentiment_truth"], g["prediction"], labels=LABELS))
