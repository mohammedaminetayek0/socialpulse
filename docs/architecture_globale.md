# SOC-4 : architecture globale de SocialPulse

## 1. Objectif et périmètre
Plateforme de Social Media Intelligence de bout en bout sur des données 100 % synthétiques (X, Instagram, TikTok, Reddit).
Volume cible indicatif et paramétrable : 100 000 utilisateurs, 1 000 000 de publications, plusieurs millions d'interactions.

## 2. Vue d'ensemble
```text
Python/Faker -> Kafka (5 topics) -> Bronze (MinIO + Iceberg)
     |                                   ^
     +------ plan B : JSON/Parquet ------+
Bronze -> Spark -> Silver -> NLP et tendances -> Gold -> PostgreSQL -> Streamlit
```

## 3. Les sept phases
| Phase | Technologie | Entrée | Sortie | Responsable |
|---|---|---|---|---|
| 1. Génération | Python, Faker | configuration | événements JSON | Anas |
| 2. Ingestion | Apache Kafka (KRaft) | JSON | 5 topics | Anas |
| 3. Bronze | MinIO, Iceberg | topics | données brutes immuables | Anas |
| 4. Silver et Gold | PySpark | Bronze | données nettoyées et agrégées | Anas |
| 5. IA | CamemBERT ou XLM-RoBERTa | Silver | sentiments, tendances | Amine |
| 6. Data Warehouse | PostgreSQL 16 | Gold | 4 faits, 6 dimensions | Amine |
| 7. BI | Streamlit | PostgreSQL | 4 dashboards | Amine |

## 4. Topics Kafka
`social.users`, `social.posts`, `social.comments`, `social.reactions`, `social.shares`.
Messages JSON partitionnés par clé (utilisateur ou plateforme).

## 5. Couches Medallion
- **Bronze** : brut, immuable, partitionné par date d'ingestion et plateforme.
- **Silver** : déduplication UUID, gestion des nulls, UTC/UTF-8, extraction hashtags et mentions, typage.
- **Gold** : agrégations horaires et journalières, KPIs, scores NLP, tables alignées sur le schéma en étoile.

## 6. Déploiement (Docker Compose)
Réseau `socialpulse_net`, volumes `minio_data` et `pg_warehouse`.

| Service | Ports |
|---|---|
| kafka-broker | 9092 |
| minio-s3 | 9000, 9001 |
| spark-cluster | 8080, 7077 |
| postgres-dw | 5432 |
| streamlit-bi | 8501 |

Autres services : python-generator, nlp-service.

## 7. Règles d'intégration
- Chaque étape échange des données selon un contrat : schéma JSON, table Iceberg ou table SQL.
- Identifiants UUID, horodatage ISO-8601 en UTC.
- `sentiment_truth` sert uniquement à l'évaluation du modèle.
- Toute modification d'un contrat passe par une Pull Request relue par l'autre membre.
- Kafka bloqué au-delà de J4 (28 déc.) : activer le dépôt batch JSON/Parquet vers MinIO.

## 8. Risques
| Risque | Mitigation |
|---|---|
| Délai de 3 semaines | socle d'abord, modules optionnels abandonnés en premier |
| RAM/CPU limitées | volume progressif, lots, limites mémoire Docker |
| Intégration Kafka/Spark | tests dès la semaine 1, plan B |
| Données peu réalistes | templates variés, lois de Pareto |
| NLP lent ou imprécis | inférence batch, modèle compact, évaluation annotée |

## 9. Optionnel (hors sprints actifs)
Airflow, BERTopic, détection d'anomalies avancée, Power BI.

## 10. Schémas
### Lakehouse et Data Warehouse
![Architecture Lakehouse et Data Warehouse](images/lakehouse_dw.jpeg)

### IA / NLP et validation
![Pipeline IA et protocole de validation](images/ia_validation.jpeg)

### Feuille de route
![Feuille de route Agile](images/planning.jpeg)

> Note : cette feuille de route (23 déc. au 12 janv.) diffère du planning Jira détaillé (25 déc. au 12 janv.) ; à harmoniser en équipe.
