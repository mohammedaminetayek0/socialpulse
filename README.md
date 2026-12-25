# SocialPulse — Social Media Intelligence Platform

Plateforme Big Data, Data Warehousing et IA/NLP sur données sociales 100 % synthétiques (**X/Twitter**, **Instagram**, **TikTok**, **Reddit**) — **EMG Rabat (2026–2027)**, soutenance prévue le **12 janvier 2027**.

---

## Livrables `SOC-4` (Architecture & Contrats de données JSON)

- [Architecture globale](docs/architecture_globale.md)
- [Validation des contrats JSON](docs/validation_contrats.md)
- [Stratégie DW et KPIs](docs/strategie_dw_kpis.md)
- `contracts/` : **6 schémas JSON** (`user`, `post`, `comment`, `reaction`, `share`, `hashtag`) et leurs exemples dans `contracts/examples/`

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

## Arborescence

```text
socialpulse/
├── contracts/               # SOC-4 : 6 JSON Schemas + examples/
├── docs/                    # SOC-4 : architecture, DW/KPIs, images
├── infra/postgres/init/     # SOC-5 : 00_init_db.sql
├── services/
│   ├── streamlit-bi/        # Dockerfile + app.py (diagnostic live)
│   ├── python-generator/    # Emplacement SOC-6 / SOC-8
│   └── nlp-service/         # Emplacement SOC-9 / SOC-15 / SOC-17
├── spark-apps/              # Scripts PySpark montés dans Spark (SOC-13+)
├── docker-compose.yml
├── .env.example
├── Makefile
└── SOC-5_verification_report.txt
```
