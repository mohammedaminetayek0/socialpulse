# Générateur Synthétique (`SOC-6` / `SOC-8`)

Ce service produit des jeux de données **100 % synthétiques**, **reproductibles** (graine `--seed`) et **strictement conformes aux schémas JSON `SOC-4`** (`contracts/*.schema.json`, Draft 2020-12) :

- `hashtags.jsonl` (`contracts/hashtag.schema.json`) : référentiel thématique avec indicateurs d'événements viraux ;
- `users.jsonl` (`contracts/user.schema.json`) : 4 plateformes (`x`, `instagram`, `tiktok`, `reddit`), localisation détaillée (`Maroc` + international), abonnés selon une **loi de Pareto** et badge `verified` corrélé ;
- `posts.jsonl` (`contracts/post.schema.json`) : contenus bilingues `fr`/`en`, `sentiment_truth` (`positive`/`neutral`/`negative`) pour l'évaluation NLP, activité auteur Pareto, pics viraux temporels, `hashtags` sans `#` et cohérence `post.timestamp >= user.created_at` ;
- `comments.jsonl` (`contracts/comment.schema.json`) : commentaires bilingues corrélés à la polarité du post + fils de discussion (`reply_to_id` optionnel, omis si absent) ;
- `reactions.jsonl` (`contracts/reaction.schema.json`) : 6 types de réactions pondérés par `sentiment_truth` ;
- `shares.jsonl` (`contracts/share.schema.json`) : 4 canaux de partage (`feed`, `story`, `direct`, `external`).

## Profils de volume (`config.yaml`)

| Profil | Utilisateurs | Publications | Usage |
|---|---:|---:|---|
| `dev` | 1 000 | 10 000 | Développement rapide & vérification |
| `p10` | 10 000 | 100 000 | Benchmark palier 10 % |
| `p50` | 50 000 | 500 000 | Benchmark palier 50 % |
| `p100` | 100 000 | 1 000 000 | Volume cible complet |

## Utilisation locale

```bash
cd services/python-generator
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Génération + validation stricte SOC-4 (profil dev -> data/generated/dev/)
python -m generator.main --profile dev --validate

# Palier 10 % avec graine fixe
python -m generator.main --profile p10 --seed 42 --validate

# Tests unitaires et de conformité
pytest -v
```

*(Les sorties volumineuses sont écrites dans `data/generated/`, dossier ignoré par `.gitignore`.)*

## Kafka (`SOC-10`)
```bash
# Publication des 5 flux JSONL vers Kafka (localhost:9092)
python -m generator.kafka_producer --bootstrap-servers localhost:9092 --data-dir ../../data/generated/dev

# Vérification des 5 topics, offsets par partition et schémas SOC-4
python -m generator.kafka_verify --bootstrap-servers localhost:9092 --sample 5
```

## Prochaine étape (`SOC-11`)
Ingestion depuis Kafka vers **MinIO / Apache Iceberg** (couche **Bronze** partitionnée par date et plateforme) + script de repli batch Parquet.
*(Option disponible : `--skip-interactions` pour générer uniquement les 3 entités `SOC-6`.)*
