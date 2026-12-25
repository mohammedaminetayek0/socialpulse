# SocialPulse Platform — Environnement Docker Compose (`SOC-5`)

Socle d'infrastructure conteneurisé du projet **SocialPulse — Social Media Intelligence Platform** (EMG Rabat, 2026–2027), correspondant au ticket Jira **`SOC-5`** (*J1 - Environnement Docker Compose (`socialpulse_net`)*).

## Services inclus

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

> **Note sur les ports locaux :** sur cette machine, les ports `5432` et `8080` étaient déjà occupés au moment de la configuration. Le fichier `.env` local mappe donc **PostgreSQL sur `5433`** et **Spark UI sur `8088`** (les ports standards restent documentés dans `.env.example`).

## Limites mémoire (mitigation risque R2)

Le total maximal cumulé du socle principal est plafonné à **~7,9 Go de RAM** (`minio` 512 Mo, `kafka` 1,5 Go, `spark-master` 1,5 Go, `spark-worker` 2,5 Go, `postgres` 1 Go, `streamlit` 768 Mo).

## Démarrage rapide

1. **Démarrez Docker Desktop** (ou le démon Docker).
2. Lancez depuis ce dossier :
   ```bash
   docker compose config          # Vérifie la syntaxe
   docker compose up -d --build   # Démarre le socle SOC-5
   docker compose ps              # Vérifie la santé des services
   ```
   *(Ou avec le `Makefile` : `make up`, `make status`, `make logs`, `make down`, `make up-optional`.)*

## URLs locales d'accès

- **Streamlit (statut plateforme)** : `http://localhost:8501`
- **MinIO Console** : `http://localhost:9001` *(identifiants dans `.env`)*
- **Spark Master UI** : `http://localhost:8088`
- **Spark Worker UI** : `http://localhost:8081`
- **PostgreSQL DW** : `localhost:5433` (`socialpulse_dw`)
- **Kafka (depuis l'hôte)** : `localhost:9092` *(depuis Docker : `kafka-broker:29092`)*

## Topics Kafka créés automatiquement

- `social.posts`
- `social.comments`
- `social.reactions`
- `social.shares`
- `social.users`

## Arborescence

```text
SocialPulse_Platform/
├── docker-compose.yml
├── .env.example
├── .env                 # Local uniquement (ignoré par Git)
├── .gitignore
├── Makefile
├── README.md
├── infra/postgres/init/00_init_db.sql
├── services/
│   ├── streamlit-bi/    # Dockerfile + app.py (page de diagnostic live)
│   ├── python-generator/# Emplacement SOC-6 / SOC-8
│   └── nlp-service/     # Emplacement SOC-9 / SOC-15 / SOC-17
└── spark-apps/          # Scripts PySpark montés dans Spark (SOC-13+)
```
