# SOC-7 : conception du schéma en étoile (4 faits, 6 dimensions)

## 1. Vue d'ensemble
![Schéma détaillé](images/star_schema_detaille.png)

Modélisation de Kimball en constellation : les faits partagent des dimensions conformes. Base PostgreSQL, alimentée par la couche Gold.

## 2. Matrice de bus
| Fait | date | platform | user | topic | sentiment | location |
|---|---|---|---|---|---|---|
| fact_social_engagement | X | X | X | X |  | X |
| fact_sentiment | X | X |  | X | X | X |
| fact_trend | X | X |  | X |  |  |
| fact_user_activity | X | X | X |  |  |  |

## 3. Dimensions

### dim_date
Grain : 1 ligne par heure. Source : horodatages des événements.

| Colonne | Type | Contrainte |
|---|---|---|
| date_key | INT | PK |
| full_date | DATE |  |
| hour | SMALLINT |  |
| day | SMALLINT |  |
| week | SMALLINT |  |
| month | SMALLINT |  |
| quarter | SMALLINT |  |
| year | SMALLINT |  |
| is_weekend | BOOLEAN |  |

### dim_platform
Grain : 4 lignes. Source : référentiel fixe.

| Colonne | Type | Contrainte |
|---|---|---|
| platform_key | SMALLINT | PK |
| platform_name | VARCHAR(20) | UQ |
| category | VARCHAR(30) |  |
| region_focus | VARCHAR(30) |  |

### dim_user
Grain : 1 ligne par utilisateur. Source : contrat User.

| Colonne | Type | Contrainte |
|---|---|---|
| user_key | BIGINT | PK |
| user_id | UUID | UQ |
| username | VARCHAR(100) |  |
| account_type | VARCHAR(20) |  |
| followers_cnt | INT |  |
| follower_tier | VARCHAR(10) |  |
| is_verified | BOOLEAN |  |

### dim_topic
Grain : 1 ligne par hashtag. Source : contrat Hashtag.

| Colonne | Type | Contrainte |
|---|---|---|
| topic_key | INT | PK |
| hashtag | VARCHAR(100) | UQ |
| topic_label | VARCHAR(100) |  |
| cluster_id | INT | NULL |

### dim_sentiment
Grain : 3 labels x 3 niveaux = 9 lignes. Source : modèle NLP.

| Colonne | Type | Contrainte |
|---|---|---|
| sentiment_key | SMALLINT | PK |
| label | VARCHAR(10) |  |
| polarity_band | VARCHAR(10) |  |
| confidence_tier | VARCHAR(10) |  |

### dim_location
Grain : 1 ligne par ville. Source : User.location.

| Colonne | Type | Contrainte |
|---|---|---|
| location_key | INT | PK |
| country | VARCHAR(60) |  |
| region | VARCHAR(60) |  |
| city | VARCHAR(60) |  |
| timezone | VARCHAR(40) |  |

## 4. Faits

### fact_social_engagement
Grain : 1 ligne par publication. Clés étrangères : date_key, platform_key, user_key, topic_key, location_key.

| Colonne | Type | Rôle ou additivité |
|---|---|---|
| post_id | UUID | UQ |
| reactions_cnt | INT | additive |
| likes_cnt | INT | additive |
| comments_cnt | INT | additive |
| shares_cnt | INT | additive |
| engagement_rate | NUMERIC(12,4) | non additive |

### fact_sentiment
Grain : 1 ligne par jour, plateforme, topic, sentiment, lieu. Clés étrangères : date_key, platform_key, topic_key, sentiment_key, location_key.

| Colonne | Type | Rôle ou additivité |
|---|---|---|
| posts_cnt | INT | additive |
| sentiment_score | NUMERIC(5,4) | moyenne |
| confidence | NUMERIC(5,4) | moyenne |

### fact_trend
Grain : 1 ligne par topic, plateforme, fenêtre. Clés étrangères : date_key, platform_key, topic_key.

| Colonne | Type | Rôle ou additivité |
|---|---|---|
| window_hours | SMALLINT | grain |
| mention_volume | INT | additive |
| velocity_score | NUMERIC(12,4) | non additive |
| is_emerging_flag | BOOLEAN | indicateur |

### fact_user_activity
Grain : 1 ligne par utilisateur, plateforme, jour. Clés étrangères : date_key, platform_key, user_key.

| Colonne | Type | Rôle ou additivité |
|---|---|---|
| posts_published | INT | additive |
| interactions_given | INT | additive |
| influence_index | NUMERIC(6,4) | semi-additive |

## 5. Règles de conception
- Les clés de substitution (`*_key`) sont générées par le DW ; les UUID restent des clés naturelles.
- `date_key` au format AAAAMMJJHH. Les faits journaliers utilisent l'heure 00.
- Clé `-1` = valeur inconnue (post sans hashtag, lieu absent).
- Un seul topic principal par post : le premier hashtag.
- `dim_user` en SCD type 1 (la valeur est écrasée) : l'historique des abonnés n'est pas conservé.
- `dim_location` décrit le lieu de l'auteur.

## 6. Calcul des mesures
| Mesure | Calcul |
|---|---|
| likes_cnt | réactions `like` et `love` |
| engagement_rate | (reactions_cnt + comments_cnt + shares_cnt) / followers_cnt, NULL si 0 |
| velocity_score | (m(t) - m(t-1)) / max(m(t-1), 1) |
| moyennes de sentiment | pondérées par posts_cnt : SUM(score x posts_cnt) / SUM(posts_cnt) |

## 7. Questions OLAP couvertes
| Question | Fait | Opération |
|---|---|---|
| Engagement par mois et plateforme | fact_social_engagement | ROLLUP |
| Sentiment par pays et plateforme | fact_sentiment | CUBE, Slice and Dice |
| Hashtags émergents | fact_trend | Drill-down |
| Top influenceurs | fact_user_activity | classement |

## 8. Suite
Les scripts SQL DDL seront écrits à partir de ce document (tickets suivants).
