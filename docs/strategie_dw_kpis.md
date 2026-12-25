# SOC-4 : stratégie Data Warehouse et KPIs (proposition)

## 1. Objectif
Répondre à quatre questions : quelle est l'activité, quel est le sentiment, quelles sont les tendances, qui sont les utilisateurs influents ?

## 2. Approche
Modélisation de Kimball, schéma en constellation sous PostgreSQL, clés de substitution (surrogate keys), alimentation par la couche Gold.

## 3. Dimensions
| Dimension | Attributs | Source |
|---|---|---|
| dim_date | date, heure, jour, semaine, mois, trimestre, année, week-end | horodatages |
| dim_platform | nom, catégorie, région cible | référentiel |
| dim_user | pseudo, abonnés, type, tranche, vérifié | User |
| dim_topic | hashtag, libellé, cluster (optionnel) | Hashtag |
| dim_sentiment | label, bande de polarité, niveau de confiance | NLP |
| dim_location | pays, région, ville, fuseau | User.location |

## 4. Faits
| Fait | Grain | Mesures |
|---|---|---|
| fact_social_engagement | publication | likes_cnt, comments_cnt, shares_cnt, engagement_rate (non additive) |
| fact_sentiment | date, plateforme, topic, sentiment, lieu | posts_cnt, sentiment_score, confidence |
| fact_trend | topic, fenêtre, plateforme | mention_volume, velocity_score, is_emerging_flag |
| fact_user_activity | utilisateur, plateforme, jour | posts_published, interactions_given, influence_index |

Un post à plusieurs hashtags a un seul topic principal dans fact_social_engagement, pour éviter le double comptage.

## 5. KPIs
| KPI | Formule | Dashboard |
|---|---|---|
| Volume de publications | nombre de posts distincts | Global Overview |
| DAU / MAU | utilisateurs avec au moins une action par jour / mois | Global Overview |
| Taux d'engagement | (réactions + commentaires + partages) / abonnés, vide si 0 | Global, User |
| Sentiment net | (positifs - négatifs) / posts analysés | Sentiment |
| Vélocité hashtag | (m(t) - m(t-1)) / max(m(t-1), 1) | Trend |
| Indice d'influence | 0,5 x abonnés normalisés + 0,5 x engagement normalisé | User |

`likes_cnt` compte les réactions de type `like` et `love` ; le taux d'engagement compte toutes les réactions.

## 6. OLAP prévu
- **Roll-up** : heure, jour, mois.
- **Drill-down** : plateforme, topic, publication.
- **Slice and Dice** : sentiment par plateforme, pays et période.

## 7. Contrôles qualité
Intégrité référentielle, réconciliation des totaux Gold / PostgreSQL, vérification des agrégats sur un échantillon.

## 8. Modèle en étoile
![Modèle dimensionnel](images/lakehouse_dw.jpeg)

## 9. Maquette des dashboards (données illustratives)
![Maquette des 4 dashboards Streamlit](images/dashboards.jpeg)
