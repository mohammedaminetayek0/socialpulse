<div align="center">

<img src="assets/header.svg" width="100%" alt="SocialPulse — Social Media Intelligence Platform">

Plateforme **Big Data, Data Warehousing et IA/NLP** sur données sociales **100 % synthétiques**<br>
**X/Twitter · Instagram · TikTok · Reddit** — EMG Rabat (2026–2027) — soutenance prévue le **12 janvier 2027**

![Kafka](https://img.shields.io/badge/Kafka-3.9.0-101D32?style=for-the-badge&logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5.3-16A6A0?style=for-the-badge&logo=apachespark&logoColor=white)
![Iceberg](https://img.shields.io/badge/Apache_Iceberg-v2-101D32?style=for-the-badge&logo=apache&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-16A6A0?style=for-the-badge&logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-101D32?style=for-the-badge&logo=docker&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-BI-16A6A0?style=for-the-badge&logo=streamlit&logoColor=white)

[**Démarrage**](#-démarrage-rapide) · [**Architecture**](#-architecture) · [**Avancement**](#-avancement) · [**Livrables**](#-livrables) · [**Structure**](#-arborescence)

<img src="assets/kpis.svg" width="100%" alt="Chiffres clés">

</div>

<img src="assets/divider.svg" width="100%" alt="">

## 🏗 Architecture

<img src="assets/pipeline.svg" width="100%" alt="Pipeline de données SocialPulse">

## ⚡ Démarrage rapide

```bash
cp .env.example .env            # Adaptez les ports si 5432/8080 sont occupés
docker compose config           # Vérifie la syntaxe
docker compose up -d --build    # Démarre le socle SOC-5 (~7,9 Go RAM max)
docker compose ps               # Vérifie la santé des services
```

Raccourcis `Makefile` : `make up` · `make status` · `make logs` · `make down` · `make up-optional`

| Interface | Adresse locale |
| :--- | :--- |
| Streamlit (statut plateforme) | `http://localhost:8501` |
| Console MinIO (identifiants dans `.env`) | `http://localhost:9001` |
| Spark Master / Worker | `http://localhost:8088` / `http://localhost:8081` |
| PostgreSQL DW `socialpulse_dw` (`staging`, `dw`, `analytics`) | `localhost:5433` |
| Kafka (depuis Docker : `kafka-broker:29092`) | `localhost:9092` |

**Topics :** `social.posts` · `social.comments` · `social.reactions` · `social.shares` · `social.users`

<img src="assets/divider.svg" width="100%" alt="">

## 🗺 Avancement

<img src="assets/sprints.svg" width="100%" alt="Avancement des sprints">

<details>
<summary><b>Détail des tickets et responsables</b></summary>

| Sprint | Ticket | Tâche | Responsable | Statut |
| :---: | :--- | :--- | :--- | :---: |
| 1 | `SOC-4` | Architecture globale et 6 contrats JSON (`Draft 2020-12`) | Mohammed Amine Tayek | ✅ |
| 1 | `SOC-5` | Environnement Docker Compose (`socialpulse_net`) | Anas Haddou | ✅ |
| 1 | `SOC-6` | Générateurs Python/Faker (`users`, `posts`, `hashtags`) | Anas Haddou | ✅ |
| 1 | `SOC-7` | Conception Star Schema (4 faits, 6 dimensions) | Mohammed Amine Tayek | ✅ |
| 1 | `SOC-8` | Générateurs d'interactions (`comments`, `reactions`, `shares`) | Anas Haddou | ✅ |
| 1 | `SOC-9` | Environnement NLP et jeu de test annoté | Mohammed Amine Tayek | ✅ |
| 1 | `SOC-10` | Kafka (5 topics sociaux et producers Python) | Anas Haddou | ✅ |
| 1 | `SOC-11` | Ingestion MinIO / Iceberg (Bronze et repli batch) | Anas Haddou | ✅ |
| 1 | `SOC-12` | Scripts SQL DDL du Data Warehouse PostgreSQL | Mohammed Amine Tayek | ✅ |
| 1 | `SOC-13` | Initiation PySpark et démo de fin de Sprint 1 | Anas Haddou | ✅ |
| 2 | `SOC-14` | Jobs PySpark couche Silver (nettoyage et dédup) | Anas Haddou | ✅ |

</details>

<img src="assets/divider.svg" width="100%" alt="">

## 📦 Livrables

Cliquez sur un ticket pour afficher ses détails.

<details>
<summary><b>SOC-4</b> · Architecture et contrats de données JSON</summary>

- [Architecture globale](docs/architecture_globale.md)
- [Validation des contrats JSON](docs/validation_contrats.md)
- [Stratégie DW et KPIs](docs/strategie_dw_kpis.md)
- `contracts/` : **6 schémas JSON** (`user`, `post`, `comment`, `reaction`, `share`, `hashtag`), exemples dans `contracts/examples/`
- [Rapport de vérification](SOC-4_verification_report.txt)

</details>

<details>
<summary><b>SOC-5</b> · Environnement Docker Compose <code>socialpulse_net</code></summary>

| Service | Image | Rôle | Port hôte (`.env`) | Port interne | Volume |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `minio-s3` | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` | Stockage objet S3 (miroir communautaire MinIO) | `9000` / `9001` | `9000` / `9001` | `minio_data` |
| `minio-init` | `pgsty/mc:RELEASE.2026-12-16T00-00-00Z` | Buckets `bronze`, `silver`, `gold`, `iceberg-warehouse` | — | — | — |
| `kafka-broker` | `apache/kafka:3.9.0` | Bus d'événements KRaft (sans Zookeeper) | `9092` | `29092` | `kafka_data` |
| `kafka-init` | `apache/kafka:3.9.0` | Création des 5 topics `social.*` | — | — | — |
| `spark-master` | `apache/spark:3.5.3` | `spark://spark-master:7077` | `8088` / `7077` | `8080` / `7077` | `./spark-apps` |
| `spark-worker` | `apache/spark:3.5.3` | 2 cœurs, 2 Go RAM | `8081` | `8081` | `./spark-apps` |
| `postgres-dw` | `postgres:16-alpine` | Data Warehouse | `5433` | `5432` | `pg_warehouse` |
| `streamlit-bi` | Build local | Statut live et 4 futurs dashboards | `8501` | `8501` | `./services/streamlit-bi` |
| `airflow` *(opt.)* | `apache/airflow:2.10.4` | Orchestration (`--profile optional`) | `8085` | `8080` | — |

</details>

<details>
<summary><b>SOC-6</b> · Générateurs <code>users</code>, <code>posts</code>, <code>hashtags</code></summary>

Le [générateur Python](services/python-generator/README.md) produit des données **synthétiques**, **reproductibles** (`seed: 42`) et validées contre les schémas `SOC-4` (`Draft 2020-12`, `additionalProperties: false`).

- **`hashtags.jsonl`** : 35 hashtags catégorisés (tech, IA, Maroc, innovation, incident, sport…) avec drapeaux d'événements viraux.
- **`users.jsonl`** : 4 plateformes, localisations réelles avec fuseaux horaires, abonnés selon une **loi de Pareto**, badge `verified` corrélé.
- **`posts.jsonl`** : écriture streaming, contenus `fr`/`en` avec `sentiment_truth`, activité Pareto, pics viraux, `hashtags` sans `#`, `post.timestamp >= user.created_at`.

```bash
cd services/python-generator
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m generator.main --profile dev --validate            # 1k users / 10k posts
python -m generator.main --profile p10 --seed 42 --validate  # aussi : p50, p100
pytest -v
```

Paliers : `dev` (1k/10k), `p10` (10k/100k), `p50` (50k/500k), `p100` (100k/1M).

**Mesures (`dev`)** : `3 passed` (`0,46 s`) · `32 573 posts/sec` (`0,307 s`) · `0` erreur, violation FK, temporelle ou de plateforme · top 10 % des comptes = `83,52 %` des abonnés · `4,14 %` de posts viraux.

[Rapport de vérification](SOC-6_verification_report.txt) · les données de `data/` sont ignorées par Git.

</details>

<details>
<summary><b>SOC-7</b> · Schéma en étoile (4 faits, 6 dimensions)</summary>

- [Conception détaillée](docs/conception_star_schema.md)
- **Faits** : `fact_social_engagement`, `fact_sentiment`, `fact_trend`, `fact_user_activity`
- **Dimensions** : `dim_date`, `dim_platform`, `dim_user`, `dim_topic`, `dim_sentiment`, `dim_location`
- [Rapport de vérification](SOC-7_verification_report.txt) (contrôle documentaire ; DDL livré ensuite dans `SOC-12`)

![Schéma en étoile détaillé](docs/images/star_schema_detaille.png)

</details>

<details>
<summary><b>SOC-8</b> · Générateurs d'interactions</summary>

Extension du [générateur](services/python-generator/README.md) : 3 flux `JSONL` en streaming, conformes à `contracts/{comment,reaction,share}.schema.json`.

- **`comments.jsonl`** : `fr`/`en`, corrélés à `sentiment_truth`, fils de discussion via `reply_to_id` (parent antérieur du même post, omis si absent).
- **`reactions.jsonl`** : `like`, `love`, `haha`, `wow`, `sad`, `angry`, pondérés selon la polarité.
- **`shares.jsonl`** : `feed`, `story`, `direct`, `external`.
- **Cohérence** : boost viral et portée auteur, délai exponentiel, `created_at >= max(post.timestamp, user.created_at)`, plateforme alignée.

**Mesures (`dev`)** : `6 passed` (`1,68 s`), avec `> 3×` plus de réactions sur les posts viraux · `70 119` enregistrements en `1,31 s` (`53 526/sec`) : `35` hashtags, `1 000` users, `10 000` posts, `10 190` comments (dont `1 128` réponses), `40 708` reactions, `8 186` shares · `0` erreur ou violation (FK, temps, plateforme, `reply_to_id`).

[Rapport de vérification](SOC-8_verification_report.txt)

</details>

<details>
<summary><b>SOC-9</b> · Environnement NLP et jeu de test annoté</summary>

Voir [nlp-service](services/nlp-service/README.md).

- **Jeu de test** : `testset_annote/testset.{csv,jsonl}`, `600` posts conformes à `post.schema.json` (`100` par langue et par sentiment), annotés par `sentiment_truth`.
- **Scripts** : `build_testset.py` et `evaluate.py`.
- **Modèle** : `cardiffnlp/twitter-xlm-roberta-base-sentiment`, sans réentraînement.

| Périmètre | Accuracy | F1 macro |
| :--- | :---: | :---: |
| Global | `0,980` | `0,980` |
| `en` | `1,000` | `1,000` |
| `fr` | `0,960` | `0,960` |

> [!WARNING]
> Les textes sont issus de phrases types : ces scores ne sont pas représentatifs de vrais réseaux sociaux.

[Rapport de vérification](SOC-9_verification_report.txt)

</details>

<details>
<summary><b>SOC-10</b> · Kafka KRaft et producers Python</summary>

- [create_topics.sh](infra/kafka/create_topics.sh) : création idempotente des 5 topics (3 partitions, RF=1) et `--describe`.
- [kafka_producer.py](services/python-generator/generator/kafka_producer.py) : `kafka-python-ng`, `acks=all`, `gzip`, clé `user_id` / `post_id`.
- [kafka_verify.py](services/python-generator/generator/kafka_verify.py) : partitions, offsets, validation des messages contre `SOC-4`.
- [Tests unitaires](services/python-generator/tests/test_soc10_kafka_producer.py) : mapping, clés, sérialisation UTF-8.

**Mesures (broker live, `dev`)** : `9 passed` (`1,77 s`, `SOC-6` + `8` + `10`) · `70 084` événements en `4,75 s` (`14 745/sec`, `0` perte) · `25/25` échantillons valides.

| Topic | Messages | Répartition par partition |
| :--- | ---: | :--- |
| `social.users` | 1 000 | 332 / 349 / 319 |
| `social.posts` | 10 000 | 3 330 / 3 437 / 3 233 |
| `social.comments` | 10 190 | 3 479 / 3 400 / 3 311 |
| `social.reactions` | 40 708 | 13 845 / 13 686 / 13 177 |
| `social.shares` | 8 186 | 2 740 / 2 766 / 2 680 |

```bash
./infra/kafka/create_topics.sh
cd services/python-generator
.venv/bin/python -m generator.kafka_producer --bootstrap-servers localhost:9092 --data-dir ../../data/generated/dev
.venv/bin/python -m generator.kafka_verify --bootstrap-servers localhost:9092 --sample 5
```

[Rapport de vérification](SOC-10_verification_report.txt)

</details>

<details>
<summary><b>SOC-11</b> · Lakehouse Bronze (MinIO / Iceberg v2)</summary>

Catalogue **JDBC Iceberg dans PostgreSQL** (`iceberg_catalog`) et stockage **MinIO S3A** (`iceberg-warehouse/`, `bronze/`), partagés avec PySpark sans conteneur supplémentaire.

- [download_jars.sh](infra/spark/download_jars.sh) : 8 JARs pour Spark `3.5.3` / Hadoop `3.3.4` / Scala `2.12` (`iceberg-spark-runtime-3.5`, `hadoop-aws`, `aws-java-sdk-bundle`, `spark-sql-kafka-0-10`, `kafka-clients`, `commons-pool2`, `postgresql`), dans `infra/spark/jars/` (ignoré par Git).
- [01_iceberg_catalog.sql](infra/postgres/init/01_iceberg_catalog.sql) : schéma `iceberg_catalog`.
- [common.py](spark-apps/common.py) : `SparkSession` partagée.
- [ingest_bronze_kafka.py](spark-apps/ingest_bronze_kafka.py) : **mode principal**, 5 topics + `hashtags.jsonl` vers 6 tables `socialpulse.bronze.*` (partitions `ingestion_date` / `platform`, `raw_json` et métadonnées Kafka) + copie Parquet.
- [ingest_bronze_batch.py](spark-apps/ingest_bronze_batch.py) : **plan B**, JSONL vers `s3a://bronze/batch_fallback/`, sans Kafka.
- [verify_bronze.py](spark-apps/verify_bronze.py) : snapshots, schémas, comptages, partitions.

**Mesures (`2026-12-27`)** : Kafka → Iceberg + Parquet, `70 119` lignes en `24,30 s` (`0` perte) · plan B en `12,38 s` · `6` tables au catalogue (`format-version=2`).

[Rapport de vérification](SOC-11_verification_report.txt)

</details>

<details>
<summary><b>SOC-12</b> · DDL du Data Warehouse PostgreSQL</summary>

[02_dw_star_schema.sql](infra/postgres/init/02_dw_star_schema.sql) : schéma `dw`, `6` dimensions, `4` faits, `16` clés étrangères, `13` index et données de référence. Script réexécutable, testé sur PostgreSQL 16.

```bash
docker compose up -d postgres-dw
docker compose exec postgres-dw psql -U socialpulse -d socialpulse_dw -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/02_dw_star_schema.sql
```

[Rapport de vérification](SOC-12_verification_report.txt)

</details>

<details>
<summary><b>SOC-13</b> · Initiation PySpark et démo de fin de Sprint 1</summary>

[demo_sprint1.py](spark-apps/demo_sprint1.py) valide la chaîne sur le cluster Spark Standalone (`3.5.3`, executor 2 cœurs / 1 Go) :

- lecture des 6 tables Bronze et time-travel (`VERSION AS OF`) ;
- concordance Iceberg, Parquet et plan B ;
- parsing de `raw_json` : PK, 8 relations FK (dont `reply_to_id`), temps et plateforme ;
- agrégations : volumes, engagement normal vs viral, Top 10 hashtags, réactions, partages, Top 5 pays et créateurs ;
- recoupement avec le jeu de test `SOC-9`.

**Mesures (`2026-12-31`)** : `PASS` en `36,15 s` (`23,05 s` lecture et time-travel, `6,81 s` qualité, `3,56 s` agrégations) · `70 119` lignes concordantes à 100 % · `0` PK nulle ou doublon, FK orpheline, violation temporelle ou de plateforme · **`600/600`** posts `SOC-9` retrouvés.

| Moyenne par post | Viraux (`414`) | Normaux (`9 586`) |
| :--- | :---: | :---: |
| Réactions | **21,32** | 3,33 |
| Commentaires | **5,55** | 0,82 |
| Partages | **5,84** | 0,60 |

```bash
docker cp services/nlp-service/testset_annote/testset.jsonl socialpulse-spark-master:/tmp/soc9_testset.jsonl
docker exec socialpulse-spark-master sh -c 'CP=$(ls /opt/spark/extra-jars/*.jar | paste -sd: -); \
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --driver-class-path "$CP" --conf "spark.executor.extraClassPath=$CP" \
  /opt/spark-apps/demo_sprint1.py --master spark://spark-master:7077 \
  --soc9-testset /tmp/soc9_testset.jsonl'
docker exec socialpulse-spark-master rm -f /tmp/soc9_testset.jsonl
```

[Rapport de vérification](SOC-13_verification_report.txt)

</details>

<details>
<summary><b>SOC-14</b> · Couche Silver : nettoyage, déduplication, normalisation</summary>

- [silver_transforms.py](spark-apps/silver_transforms.py) : transformations pures alignées sur `SOC-4` / `SOC-12` : parsing typé, quarantaine des nulls/enums invalides, dédup UUID (`Window.partitionBy`), UTF-8 NFC sans caractères de contrôle, UTC (`event_date`, `date_key` `AAAAMMJJHH`), `follower_tier`, explosion des hashtags.
- [transform_silver.py](spark-apps/transform_silver.py) : job idempotent vers 7 tables `socialpulse.silver.{hashtags,users,posts,post_hashtags,comments,reactions,shares}` + miroir `s3a://silver/` (rejets dans `_quarantine/`).
- [verify_silver.py](spark-apps/verify_silver.py) : snapshots, parité, PK, 10 contrôles FK, format des hashtags.
- [test_silver_quality.py](spark-apps/test_silver_quality.py) : données sales (doublons, JSON cassé, nulls, enums, NFD `e\u0301 → é`, `+01:00`/`+02:00 → UTC`, `#BigData → bigdata`).

**Mesures (`2026-12-31`)**

| Étape | Résultat |
| :--- | :--- |
| Tests données sales | `PASS` (6/6 entités) |
| Bronze → Silver | `PASS` en `85,56 s` : `70 119` lignes lues, `0` rejet, `0` doublon supprimé |
| Volume Silver | `70 119` core + `20 094` `post_hashtags` = **`90 213` lignes** |
| Qualité | `PASS` en `46,74 s` : parité 7/7, `0` PK nulle/doublon, `0` FK orpheline, `0` hashtag invalide, `0` paire `(post_id, tag_name)` dupliquée |
| `posts.date_key` | `2026120100 → 2026123123` |
| Catalogue | `13` tables (`6` Bronze + `7` Silver) |

[Rapport de vérification](SOC-14_verification_report.txt)

</details>

<img src="assets/divider.svg" width="100%" alt="">

## 📁 Arborescence

```text
socialpulse/
├── assets/                      # Visuels SVG du README
├── contracts/                   # SOC-4 : 6 JSON Schemas + examples/
├── docs/                        # SOC-4 & SOC-7 : architecture, DW/KPIs, star schema, images
├── infra/
│   ├── kafka/create_topics.sh   # SOC-10 : topics
│   ├── postgres/init/           # 00_init_db.sql, 01_iceberg_catalog.sql, 02 (SOC-12)
│   └── spark/download_jars.sh   # SOC-11 : 8 JARs (jars/ ignoré)
├── services/
│   ├── streamlit-bi/            # SOC-5 : Dockerfile + app.py
│   ├── python-generator/        # SOC-6, 8, 10 : générateurs, producer, tests
│   └── nlp-service/             # SOC-9 (SOC-15 / SOC-17 à venir)
├── spark-apps/                  # SOC-11, 13, 14 : Bronze, démo, Silver
├── docker-compose.yml
├── .env.example
├── Makefile
└── SOC-{4..14}_verification_report.txt
```

<div align="center">

**SocialPulse** · EMG Rabat · 2026–2027

</div>
