# Service IA / NLP (`SOC-9` / `SOC-15` / `SOC-17`)

## SOC-9 : environnement NLP et jeu de test annoté
- `testset_annote/testset.jsonl` : 600 posts conformes à `contracts/post.schema.json` (100 par langue et par sentiment).
- `testset_annote/testset.csv` : la même sélection, pour relecture.
- `build_testset.py` : reconstruit le jeu (générateur SOC-6, profil `dev`, `seed 42`).
- `evaluate.py` : lance XLM-RoBERTa et affiche Precision, Recall, F1 et matrice de confusion.

Depuis la racine du dépôt :

    pip install -r services/nlp-service/requirements.txt
    python services/nlp-service/evaluate.py

**Limite :** l'annotation est la vérité de génération (`sentiment_truth`), pas une annotation humaine.
Les textes viennent de phrases types : les scores ne sont pas représentatifs de vrais réseaux sociaux.
`sentiment_truth` n'est jamais donné au modèle.

## Résultats (600 posts)

| Périmètre | Accuracy | F1 macro |
|---|---|---|
| global | 0,980 | 0,980 |
| en | 1,000 | 1,000 |
| fr | 0,960 | 0,960 |
