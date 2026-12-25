# SOC-4 : validation des contrats JSON

## 1. Contrats
| Contrat | Clé | Références | Topic |
|---|---|---|---|
| User | user_id | aucune | social.users |
| Post | post_id | user_id | social.posts |
| Comment | comment_id | post_id, user_id, reply_to_id (optionnel) | social.comments |
| Reaction | reaction_id | post_id, user_id | social.reactions |
| Share | share_id | post_id, user_id | social.shares |
| Hashtag | hashtag_id | référentiel | aucun |

## 2. Résultats
| Contrôle | Résultat |
|---|---|
| 6 schémas valides (JSON Schema 2020-12) | OK |
| 1 exemple conforme par schéma | OK |
| Identifiants UUID, dates UTC, 4 plateformes | OK |
| Relecture par Anas | À faire |

## 3. Choix ajoutés à la proposition (à valider)
- `platform` sur les utilisateurs et les interactions (partitionnement Bronze).
- `lang` et `sentiment_truth` sur Post ; ce dernier n'est jamais une entrée du modèle.
- `hashtags` dans Post ; Hashtag reste un référentiel.
- `location` détaillée pour dim_location.
- `created_at` sur User.
- Listes de valeurs pour account_type, reaction_type, target_channel.

## 4. Règles à tester hors schéma
- Unicité des identifiants et existence des clés référencées.
- Commentaire, réaction et partage postérieurs au post.
