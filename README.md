# SocialPulse — Social Media Intelligence Platform
 
Plateforme Big Data, Data Warehousing et IA/NLP sur données sociales 100 % synthétiques (**X/Twitter**, **Instagram**, **TikTok**, **Reddit**) — **EMG Rabat (2026–2027)**, soutenance prévue le **12 janvier 2027**.
 
## État d'avancement (Sprint 1)
 
| Ticket | Tâche | Responsable | Statut |
|---|---|---|---|
| `SOC-4` | Architecture globale & 6 contrats JSON (`Draft 2020-12`) | Mohammed Amine Tayek | ✅ Terminé |
| `SOC-5` | Environnement Docker Compose (`socialpulse_net`) | Anas Haddou | ✅ Terminé |
| `SOC-6` | Générateurs Python/Faker (`users`, `posts`, `hashtags`) | Anas Haddou | ✅ Terminé |
| `SOC-7` | Conception Star Schema (4 faits, 6 dimensions) | Mohammed Amine Tayek | ✅ Terminé |
| `SOC-8` | Générateurs interactions (`comments`, `reactions`, `shares`) | Anas Haddou | ✅ Terminé |
| `SOC-9` | Environnement NLP & jeu de test annoté | Mohammed Amine Tayek | ✅ Terminé |
| `SOC-10` | Déploiement Kafka (5 topics sociaux & producers Python) | Anas Haddou | ✅ Terminé |
| `SOC-11` | Ingestion MinIO / Apache Iceberg (Bronze + repli batch) | Anas Haddou | ✅ Terminé |
| `SOC-12` | Scripts SQL DDL Data Warehouse PostgreSQL | Mohammed Amine Tayek | ✅ Terminé |
| `SOC-13` | Initiation PySpark & Démo fin de Sprint 1 | Anas Haddou | ✅ Terminé |

## État d'avancement (Sprint 2)

| Ticket | Tâche | Responsable | Statut |
|---|---|---|---|
| `SOC-14` | Jobs PySpark couche Silver (nettoyage & dédup) | Anas Haddou | ✅ Terminé |
 
---
 
## Livrables `SOC-4` (Architecture & Contrats de données JSON)
 
- [Architecture globale](docs/architecture_globale.md)
- [Validation des contrats JSON](docs/validation_contrats.md)
- [Stratégie DW et KPIs](docs/strategie_dw_kpis.md)
- `contracts/` : **6 schémas JSON** (`user`, `post`, `comment`, `reaction`, `share`, `hashtag`) et leurs exemples dans `contracts/examples/`
- [Rapport de vérification SOC-4](SOC-4_verification_report.txt)
 
---
 
## Livrables `SOC-5` (Environnement Docker Compose — `socialpulse_net`)
 
| Service | Image | Rôle | Port hôte (`.env` local) | Port interne | Volume |
|---|---|---|---|---|---|
| `minio-s3` | `pgsty/minio:latest` | Stockage objet S3 (Data Lake, miroir communautaire MinIO) | `9000` (API) / `9001` (UI) | `9000` / `9001` | `minio_data` |
| `minio-init` | `pgsty/mc:latest` | Création auto des buckets `bronze`, `silver`, `gold`, `iceberg-warehouse` | — | — | — |
| `kafka-broker` | `apache/kafka:3.9.0` | Bus d'événements KRaft (sans Zookeeper) | `9092` | `29092` | `kafka_data` |
| `kafka-init` | `apache/kafka:3.9.0` | Création auto des 5 topics `social.*` | — | — | — |
| `spark-master` | `apache/spark:3.5.3` | Master Spark (`spark://spark-master:7077`) | `8088` (UI) / `7077` | `8080` / `7077` | `./spark-apps` |
| `spark-worker` | `apache/spark:3.5.3` | Worker PySpark (2 cœurs, 2 Go RAM) | `8081` (UI) | `8081` | `./spark-apps` |
| `postgres-dw` | `postgres:16-alpine` | Data Warehouse (`staging`, `dw`, `analytics`) | `5433` | `5432` | `pg_warehouse` |
| `streamlit-bi` | Build local | Page de statut live & futurs 4 dashboards | `8501` | `8501` | `./services/streamlit-bi` |
| `airflow` *(opt.)* | `apache/airflow:2.10.4` | Orchestration optionnelle (`--profile optional`) | `8085` | `8080` | — |
 
### Démarrage rapide
 
```bash
cp .env.example .env            # Adaptez les ports si 5432/8080 sont occupés
docker compose config           # Vérifie la syntaxe
docker compose up -d --build    # Démarre le socle SOC-5 (~7,9 Go RAM max)
docker compose ps               # Vérifie la santé des services
```
*(Raccourcis disponibles via le `Makefile` : `make up`, `make status`, `make logs`, `make down`, `make up-optional`.)*
 
### URLs locales & topics Kafka
 
- **Streamlit (statut plateforme)** : `http://localhost:8501`
- **MinIO Console** : `http://localhost:9001` *(identifiants dans `.env`)*
- **Spark Master / Worker UI** : `http://localhost:8088` / `http://localhost:8081`
- **PostgreSQL DW** : `localhost:5433` (`socialpulse_dw`) — schémas `staging`, `dw`, `analytics`
- **Kafka** : `localhost:9092` (depuis Docker : `kafka-broker:29092`) — topics : `social.posts`, `social.comments`, `social.reactions`, `social.shares`, `social.users`
 
---
 
## Livrables `SOC-6` (Générateurs Python / Faker — `users`, `posts`, `hashtags`)
 
Le service [services/python-generator/](services/python-generator/README.md) génère des données **100 % synthétiques**, **reproductibles** (`seed: 42`) et **strictement validées contre les schémas JSON `SOC-4`** (`Draft 2020-12`, `additionalProperties: false`) :
 
- **`hashtags.jsonl`** : 35 hashtags catégorisés (tech, IA, Maroc, innovation, incident, sport…) avec drapeaux d'événements viraux.
- **`users.jsonl`** : 4 plateformes (`x`, `instagram`, `tiktok`, `reddit`), localisations réelles (Maroc + international avec fuseaux horaires), abonnés suivant une **loi de Pareto** et badge `verified` corrélé.
- **`posts.jsonl`** : écriture streaming `JSONL`, contenus bilingues `fr`/`en` avec étiquette `sentiment_truth` pour l'évaluation NLP, activité auteur Pareto, pics temporels viraux, `hashtags` sans `#` et cohérence `post.timestamp >= user.created_at`.
 
### Utilisation rapide
 
```bash
cd services/python-generator
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
 
# Génération profil dev (1 000 users / 10 000 posts) + validation SOC-4
python -m generator.main --profile dev --validate
 
# Paliers disponibles : dev (1k/10k), p10 (10k/100k), p50 (50k/500k), p100 (100k/1M)
python -m generator.main --profile p10 --seed 42 --validate
 
# Tests unitaires et de conformité
pytest -v
```
 
### Vérification mesurée (`dev`, `seed: 42`)
 
- **Tests (`pytest -v`)** : `3 passed` (`0,46 s`)
- **Débit** : `32 573 posts/sec` (`0,307 s` pour `10 000` posts / `1 000` users / `35` hashtags)
- **Validation `SOC-4`** : `0` erreur, `0` violation FK, `0` violation temporelle, `0` mismatch plateforme
- **Distribution Pareto** : top 10 % des comptes = `83,52 %` des abonnés · `4,14 %` de posts viraux
- Voir le rapport complet dans [SOC-6_verification_report.txt](SOC-6_verification_report.txt). *(Les fichiers volumineux générés dans `data/` sont ignorés par Git.)*
 
---
 
## Livrables `SOC-7` (Conception Star Schema — 4 faits, 6 dimensions)
 
- [Conception détaillée du schéma en étoile](docs/conception_star_schema.md)
- **Faits** : `fact_social_engagement`, `fact_sentiment`, `fact_trend`, `fact_user_activity`
- **Dimensions** : `dim_date`, `dim_platform`, `dim_user`, `dim_topic`, `dim_sentiment`, `dim_location`
- [Rapport de vérification SOC-7](SOC-7_verification_report.txt) *(contrôle documentaire, scripts SQL DDL à venir)*
 
![Schéma en étoile détaillé](docs/images/star_schema_detaille.png)
 
---
 
## Livrables `SOC-8` (Générateurs d'interactions — `comments`, `reactions`, `shares`)
 
Extension de [services/python-generator/](services/python-generator/README.md) produisant les 3 flux d'interactions en streaming `JSONL`, **100 % conformes à `contracts/{comment,reaction,share}.schema.json` (`SOC-4`)** :
 
- **`comments.jsonl`** : commentaires bilingues `fr`/`en` corrélés à `sentiment_truth` + fils de discussion (`reply_to_id` pointant vers un commentaire parent antérieur du même post, omis quand absent).
- **`reactions.jsonl`** : 6 types (`like`, `love`, `haha`, `wow`, `sad`, `angry`) pondérés selon la polarité du post.
- **`shares.jsonl`** : 4 canaux (`feed`, `story`, `direct`, `external`).
- **Réalisme & cohérence** : boost viral (`is_viral_event`) + portée auteur (`followers_cnt`), délai exponentiel après publication, `created_at >= max(post.timestamp, user.created_at)` et plateforme alignée.
 
### Vérification mesurée (`dev`, `seed: 42`, 6 entités)
 
- **Tests (`pytest -v`)** : **`6 passed`** (`1,68 s`) — schémas, déterminisme, viralité (`> 3×` plus de réactions sur les posts viraux)
- **Volume généré** : **`70 119` enregistrements** en **`1,31 s`** (`53 526 records/sec`) — `35` hashtags, `1 000` users, `10 000` posts, `10 190` comments (dont `1 128` réponses), `40 708` reactions, `8 186` shares
- **Validation stricte `SOC-4` (6 schémas)** : `0` erreur, `0` violation FK, `0` violation temporelle, `0` mismatch plateforme, `0` violation `reply_to_id`
- Rapport complet : [SOC-8_verification_report.txt](SOC-8_verification_report.txt).
 
---
 
## Livrables `SOC-9` (Environnement NLP & jeu de test annoté)
 
Voir [services/nlp-service/](services/nlp-service/README.md) :
 
- **Jeu de test** : `testset_annote/testset.{csv,jsonl}`, `600` posts conformes à `post.schema.json` (`100` par langue `fr`/`en` et par sentiment), annotés par la vérité de génération `sentiment_truth`.
- **Scripts** : `build_testset.py` (construction) et `evaluate.py` (évaluation).
- **Modèle** : `cardiffnlp/twitter-xlm-roberta-base-sentiment`, sans réentraînement.
 
### Résultats mesurés (600 posts)
 
| Périmètre | Accuracy | F1 macro |
|---|---|---|
| global | `0,980` | `0,980` |
| en | `1,000` | `1,000` |
| fr | `0,960` | `0,960` |
 
*Limite : textes issus de phrases types, scores non représentatifs de vrais réseaux sociaux.*
 
Rapport complet : [SOC-9_verification_report.txt](SOC-9_verification_report.txt).
 
---
 
## Livrables `SOC-10` (Kafka KRaft — 5 topics & producers Python)
 
- **[infra/kafka/create_topics.sh](infra/kafka/create_topics.sh)** — Création idempotente des 5 topics (`social.users`, `social.posts`, `social.comments`, `social.reactions`, `social.shares` — 3 partitions, RF=1) et inspection `--describe`.
- **[services/python-generator/generator/kafka_producer.py](services/python-generator/generator/kafka_producer.py)** — Producer streaming (`kafka-python-ng`, `acks=all`, `gzip`) publiant les JSONL `SOC-6`/`SOC-8` vers les 5 topics avec clé de partitionnement déterministe (`user_id` / `post_id`).
- **[services/python-generator/generator/kafka_verify.py](services/python-generator/generator/kafka_verify.py)** — Vérification des partitions, offsets réels par partition et validation des messages consommés contre les schémas `SOC-4`.
- **[services/python-generator/tests/test_soc10_kafka_producer.py](services/python-generator/tests/test_soc10_kafka_producer.py)** — Tests unitaires du mapping, des clés et de la sérialisation UTF-8.
 
### Vérification mesurée (broker Kafka live, dataset `dev`)
 
- **Tests (`pytest -v`)** : **`9 passed`** (`1,77 s`) — `SOC-6` + `SOC-8` + `SOC-10`
- **Publication réelle** : **`70 084` événements** publiés et confirmés en **`4,75 s`** (**`14 745 events/sec`**, `0` perte) :
  - `social.users` : `1 000` (`332 / 349 / 319`) · `social.posts` : `10 000` (`3 330 / 3 437 / 3 233`) · `social.comments` : `10 190` (`3 479 / 3 400 / 3 311`) · `social.reactions` : `40 708` (`13 845 / 13 686 / 13 177`) · `social.shares` : `8 186` (`2 740 / 2 766 / 2 680`)
- **Validation des messages consommés** : **`25/25`** échantillons valides contre les schémas `SOC-4` (`0` erreur)
- Rapport complet : [SOC-10_verification_report.txt](SOC-10_verification_report.txt).
 
```bash
./infra/kafka/create_topics.sh
cd services/python-generator
.venv/bin/python -m generator.kafka_producer --bootstrap-servers localhost:9092 --data-dir ../../data/generated/dev
.venv/bin/python -m generator.kafka_verify --bootstrap-servers localhost:9092 --sample 5
```
 
---
 
## Livrables `SOC-11` (Data Lakehouse Bronze — MinIO / Apache Iceberg v2)
 
Architecture **catalogue JDBC Apache Iceberg dans PostgreSQL** (`iceberg_catalog`) + stockage objet **MinIO S3A** (`iceberg-warehouse/` & `bronze/`), partagée directement avec PySpark (`SOC-13+`) sans conteneur supplémentaire :
 
- **[infra/spark/download_jars.sh](infra/spark/download_jars.sh)** — Télécharge les 8 JARs compatibles Spark `3.5.3` / Hadoop `3.3.4` / Scala `2.12` (`iceberg-spark-runtime-3.5`, `hadoop-aws`, `aws-java-sdk-bundle`, `spark-sql-kafka-0-10`, `kafka-clients`, `commons-pool2`, `postgresql`) dans `infra/spark/jars/` *(ignoré par Git)*.
- **[infra/postgres/init/01_iceberg_catalog.sql](infra/postgres/init/01_iceberg_catalog.sql)** — Schéma PostgreSQL dédié `iceberg_catalog`.
- **[spark-apps/common.py](spark-apps/common.py)** — Factory `SparkSession` partagée (Iceberg JDBC + MinIO S3A).
- **[spark-apps/ingest_bronze_kafka.py](spark-apps/ingest_bronze_kafka.py)** — **Mode principal** : consomme les 5 topics Kafka + `hashtags.jsonl` et écrit les **6 tables Apache Iceberg v2** (`socialpulse.bronze.*`, partitionnées `ingestion_date` / `platform`, charge `raw_json` + métadonnées Kafka) + copie Parquet brute dans `s3a://bronze/`.
- **[spark-apps/ingest_bronze_batch.py](spark-apps/ingest_bronze_batch.py)** — **Plan B (repli batch)** : lit directement les JSONL et écrit en Parquet partitionné dans `s3a://bronze/batch_fallback/` (sans Kafka).
- **[spark-apps/verify_bronze.py](spark-apps/verify_bronze.py)** — Vérifie snapshots, schémas, comptages et partitions des 6 tables Iceberg.
 
### Vérification mesurée (`dev`, `2026-12-27`)
 
- **Ingestion Kafka → Iceberg Bronze + Parquet :** **`70 119` lignes** en **`24,30 s`** (`0` perte : `35` hashtags, `1 000` users, `10 000` posts, `10 190` comments, `40 708` reactions, `8 186` shares)
- **Plan B (repli batch direct JSONL → MinIO Parquet) :** **`70 119` lignes** en **`12,38 s`**
- **Catalogue JDBC PostgreSQL :** **6 tables** enregistrées dans `iceberg_catalog.iceberg_tables` (`format-version=2`, Parquet)
- Rapport complet : [SOC-11_verification_report.txt](SOC-11_verification_report.txt).
 
---
 
## Livrables `SOC-12` (DDL Data Warehouse PostgreSQL)
 
- [infra/postgres/init/02_dw_star_schema.sql](infra/postgres/init/02_dw_star_schema.sql) : schéma `dw` avec `6` dimensions, `4` faits, `16` clés étrangères, `13` index et les données de référence. Script réexécutable.
- [Rapport de vérification SOC-12](SOC-12_verification_report.txt) (testé sur PostgreSQL 16).
 
```bash
docker compose up -d postgres-dw
docker compose exec postgres-dw psql -U socialpulse -d socialpulse_dw -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/02_dw_star_schema.sql
```
 
---
 
## Livrables `SOC-13` (Initiation PySpark & Démo fin de Sprint 1)
 
- **[spark-apps/demo_sprint1.py](spark-apps/demo_sprint1.py)** — Validation bout en bout sur le cluster **Spark Standalone** (`spark://spark-master:7077`, Apache Spark `3.5.3`, 2 cœurs / 1 Go RAM executor) :
  - Lecture des **6 tables Apache Iceberg v2** (`socialpulse.bronze.*`) et vérification du time-travel (`VERSION AS OF <snapshot_id>`).
  - Concordance exacte des comptages avec **Parquet principal** (`s3a://bronze/`) et **Plan B repli batch** (`s3a://bronze/batch_fallback/`).
  - Parsing typé de `raw_json` selon les 6 contrats `SOC-4` : vérification PK (`null`/doublons), intégrité FK (8 relations dont `reply_to_id`), cohérence temporelle et alignement plateforme.
  - Agrégations préparatoires au Sprint 2 (Silver/Gold) : volumes par plateforme/langue, engagement moyen **normal vs viral**, Top 10 hashtags (`explode` + jointure référentiel), réactions, canaux de partage, Top 5 pays et créateurs.
  - Recoupement inter-équipe avec le jeu de test NLP **`SOC-9`** (`services/nlp-service/testset_annote/testset.jsonl`).
 
### Vérification mesurée (cluster Spark Standalone live, `2026-12-31`)
 
- **Statut global :** `PASS` en **`36,15 s`** (`23,05 s` lecture/cohérence/time-travel · `6,81 s` qualité `SOC-4` · `3,56 s` agrégations)
- **Volumes & cohérence :** **`70 119` lignes** concordantes à 100 % sur Iceberg, Parquet, Plan B batch et snapshots `VERSION AS OF`
- **Qualité `SOC-4` :** `0` PK nulle, `0` doublon PK, `0` FK orpheline (8 contrôles), `0` violation temporelle, `0` mismatch plateforme
- **Signal viral validé :** posts viraux (`414`) = `21,32` réactions / `5,55` commentaires / `5,84` partages en moyenne contre `3,33` / `0,82` / `0,60` sur les posts normaux (`9 586`)
- **Recoupement `SOC-9` :** **`600 / 600` (`100,0 %`)** posts du jeu de test NLP retrouvés dans `socialpulse.bronze.posts`
- Rapport complet : [SOC-13_verification_report.txt](SOC-13_verification_report.txt).
 
```bash
docker cp services/nlp-service/testset_annote/testset.jsonl socialpulse-spark-master:/tmp/soc9_testset.jsonl
docker exec socialpulse-spark-master sh -c 'CP=$(ls /opt/spark/extra-jars/*.jar | paste -sd: -); \
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --driver-class-path "$CP" --conf "spark.executor.extraClassPath=$CP" \
  /opt/spark-apps/demo_sprint1.py --master spark://spark-master:7077 \
  --soc9-testset /tmp/soc9_testset.jsonl'
docker exec socialpulse-spark-master rm -f /tmp/soc9_testset.jsonl
```
 
---
 
## Livrables `SOC-14` (Jobs PySpark couche Silver — nettoyage, déduplication & normalisation)

- **[spark-apps/silver_transforms.py](spark-apps/silver_transforms.py)** — Transformations PySpark pures alignées sur `SOC-4` et `SOC-12` : parsing JSON typé, filtrage des nulls/enums invalides (avec flux quarantaine), déduplication UUID déterministe (`Window.partitionBy`), normalisation UTF-8 NFC + suppression des caractères de contrôle, conversion stricte UTC (`event_date`, `date_key` `AAAAMMJJHH`), calcul `follower_tier` et normalisation/explosion des hashtags.
- **[spark-apps/transform_silver.py](spark-apps/transform_silver.py)** — Job idempotent Bronze → **7 tables Apache Iceberg v2** (`socialpulse.silver.{hashtags,users,posts,post_hashtags,comments,reactions,shares}`, catalogue JDBC PostgreSQL) + miroir Parquet `s3a://silver/` (+ `s3a://silver/_quarantine/` si rejets).
- **[spark-apps/verify_silver.py](spark-apps/verify_silver.py)** — Vérification des snapshots Iceberg, parité Iceberg ↔ Parquet, PK (`null`/doublons), 10 contrôles FK (dont `post_hashtags` et `reply_to_id`) et format des hashtags.
- **[spark-apps/test_silver_quality.py](spark-apps/test_silver_quality.py)** — Tests sur données volontairement sales (doublons UUID, JSON cassé, nulls, enums invalides, UTF-8 NFD `e\u0301 → é`, timestamps `+01:00`/`+02:00 → UTC`, `#BigData → bigdata`).

### Vérification mesurée (cluster Spark Standalone live, `2026-12-31`)

- **Tests données sales (`test_silver_quality.py`) :** **`PASS` (6/6 entités)**
- **Transformation Bronze → Silver (`transform_silver.py`) :** **`PASS` en `85,56 s`** — `70 119` lignes Bronze lues, `0` rejet, `0` doublon supprimé, `70 119` lignes core Silver + **`20 094` lignes extraites** dans `silver.post_hashtags` (**`90 213` lignes Silver**)
- **Vérification qualité (`verify_silver.py`) :** **`PASS` en `46,74 s`** — **7/7 parité Iceberg ↔ Parquet**, `0` PK nulle/doublon, **`0` FK orpheline (10 contrôles)**, `0` format hashtag invalide, `0` paire `(post_id, tag_name)` dupliquée, `posts.date_key` `2026120100 → 2026123123`
- **Catalogue JDBC PostgreSQL :** **13 tables** enregistrées (`6` `bronze` + `7` `silver`)
- Rapport complet : [SOC-14_verification_report.txt](SOC-14_verification_report.txt).

---

## Arborescence
 
```text
socialpulse/
├── contracts/                   # SOC-4 : 6 JSON Schemas + examples/
├── docs/                        # SOC-4 & SOC-7 : architecture, DW/KPIs, star schema, images
├── infra/
│   ├── kafka/create_topics.sh   # SOC-10 : création idempotente & describe des 5 topics
│   ├── postgres/init/           # SOC-5 & SOC-11 : 00_init_db.sql, 01_iceberg_catalog.sql, 02 (SOC-12)
│   └── spark/download_jars.sh   # SOC-11 : 8 JARs Iceberg/S3A/Kafka/PG (jars/ ignoré)
├── services/
│   ├── streamlit-bi/            # SOC-5 : Dockerfile + app.py (diagnostic live)
│   ├── python-generator/        # SOC-6, SOC-8 & SOC-10 : générateurs, producer Kafka, tests
│   └── nlp-service/             # SOC-9 : jeu de test & évaluation (SOC-15 / SOC-17 à venir)
├── spark-apps/                  # SOC-11, SOC-13 & SOC-14 : Bronze, démo S1, Silver (transform/verify/tests)
├── docker-compose.yml
├── .env.example
├── Makefile
├── SOC-4_verification_report.txt
├── SOC-5_verification_report.txt
├── SOC-6_verification_report.txt
├── SOC-7_verification_report.txt
├── SOC-8_verification_report.txt
├── SOC-9_verification_report.txt
├── SOC-10_verification_report.txt
├── SOC-11_verification_report.txt
├── SOC-12_verification_report.txt
├── SOC-13_verification_report.txt
└── SOC-14_verification_report.txt
```
 
