"""Référentiels métier réalistes pour la génération synthétique SocialPulse (SOC-6).

Respecte strictement les enums de SOC-4 :
  - platform: "x", "instagram", "tiktok", "reddit"
  - lang: "fr", "en"
  - sentiment_truth: "positive", "neutral", "negative"
  - tag_name: pattern ^[^#\\s]+$ (sans "#" ni espace)
"""

from __future__ import annotations

LOCATIONS: list[tuple[dict[str, str], float]] = [
    ({"country": "Maroc", "region": "Rabat-Salé-Kénitra", "city": "Rabat", "timezone": "Africa/Casablanca"}, 0.16),
    ({"country": "Maroc", "region": "Casablanca-Settat", "city": "Casablanca", "timezone": "Africa/Casablanca"}, 0.18),
    ({"country": "Maroc", "region": "Marrakech-Safi", "city": "Marrakech", "timezone": "Africa/Casablanca"}, 0.08),
    ({"country": "Maroc", "region": "Tanger-Tétouan-Al Hoceïma", "city": "Tanger", "timezone": "Africa/Casablanca"}, 0.07),
    ({"country": "Maroc", "region": "Fès-Meknès", "city": "Fès", "timezone": "Africa/Casablanca"}, 0.06),
    ({"country": "Maroc", "region": "Souss-Massa", "city": "Agadir", "timezone": "Africa/Casablanca"}, 0.05),
    ({"country": "France", "region": "Île-de-France", "city": "Paris", "timezone": "Europe/Paris"}, 0.10),
    ({"country": "France", "region": "Auvergne-Rhône-Alpes", "city": "Lyon", "timezone": "Europe/Paris"}, 0.04),
    ({"country": "Belgique", "region": "Bruxelles-Capitale", "city": "Bruxelles", "timezone": "Europe/Brussels"}, 0.03),
    ({"country": "Canada", "region": "Québec", "city": "Montréal", "timezone": "America/Toronto"}, 0.05),
    ({"country": "Espagne", "region": "Madrid", "city": "Madrid", "timezone": "Europe/Madrid"}, 0.04),
    ({"country": "Royaume-Uni", "region": "Greater London", "city": "London", "timezone": "Europe/London"}, 0.05),
    ({"country": "États-Unis", "region": "California", "city": "San Francisco", "timezone": "America/Los_Angeles"}, 0.05),
    ({"country": "Allemagne", "region": "Berlin", "city": "Berlin", "timezone": "Europe/Berlin"}, 0.04),
]

HASHTAGS_CATALOG: list[tuple[str, str, bool]] = [
    # (tag_name, category_label, viral_burst_flag)
    ("bigdata", "tech", True),
    ("ia2027", "ai", True),
    ("spark", "tech", True),
    ("kafka", "tech", False),
    ("dataengineering", "tech", False),
    ("datawarehouse", "tech", False),
    ("iceberg", "tech", False),
    ("minio", "tech", False),
    ("postgresql", "tech", False),
    ("python", "tech", False),
    ("nlp", "ai", False),
    ("camembert", "ai", False),
    ("machinelearning", "ai", False),
    ("deeplearning", "ai", False),
    ("streamlit", "bi", False),
    ("analytics", "bi", False),
    ("techmaroc", "innovation", True),
    ("rabattech", "innovation", True),
    ("emgrabat", "education", True),
    ("ingenieur", "education", False),
    ("startupmaroc", "economy", False),
    ("fintech", "economy", False),
    ("cloudoutage", "incident", True),
    ("cybersecurite", "security", True),
    ("devops", "tech", True),
    ("docker", "tech", False),
    ("kubernetes", "tech", False),
    ("opensource", "tech", False),
    ("climat", "society", False),
    ("mobilite", "society", False),
    ("football", "sport", False),
    ("botola", "sport", False),
    ("digitalisation", "economy", False),
    ("casablanca", "local", False),
    ("rabat", "local", False),
]

TOPICS_FR: list[str] = [
    "Apache Spark", "Apache Kafka", "MinIO", "Apache Iceberg", "PostgreSQL",
    "l'analyse de sentiments", "les pipelines Medallion", "Streamlit", "Docker Compose",
    "le marché tech au Maroc", "l'intelligence artificielle générative", "la cybersécurité",
    "les architectures Lakehouse", "le Data Warehousing", "la qualité des données",
    "CamemBERT", "l'écosystème open-source", "les dashboards BI", "le cloud hybride",
]

TOPICS_EN: list[str] = [
    "Apache Spark", "Apache Kafka", "MinIO S3", "Apache Iceberg", "PostgreSQL",
    "sentiment analysis", "Medallion pipelines", "Streamlit dashboards", "Docker Compose",
    "data engineering best practices", "generative AI", "cloud cybersecurity",
    "Lakehouse architectures", "Star Schema warehousing", "data quality testing",
    "XLM-RoBERTa", "open-source tooling", "real-time analytics", "modern ETL",
]

TEMPLATES: dict[str, dict[str, list[str]]] = {
    "fr": {
        "positive": [
            "Excellent retour d'expérience avec {topic} aujourd'hui ! Performances remarquables {tags}",
            "Très impressionné par les progrès sur {topic}, un vrai gain de productivité {tags}",
            "Bravo à l'équipe pour cette démonstration réussie autour de {topic} {tags}",
            "Super atelier sur {topic} : clair, concret et directement applicable {tags}",
            "Adopter {topic} a transformé notre pipeline de données en quelques jours {tags}",
            "Quelle avancée majeure pour {topic} cette année, hâte de voir la suite ! {tags}",
            "Franchement convaincu par la stabilité et la rapidité de {topic} {tags}",
            "Merci pour le partage sur {topic}, une ressource indispensable pour la communauté {tags}",
        ],
        "neutral": [
            "Point d'étape technique sur {topic} : architecture validée et tests en cours {tags}",
            "Nouvelle documentation disponible concernant la configuration de {topic} {tags}",
            "Comparaison factuelle des options de déploiement pour {topic} en environnement local {tags}",
            "Retour sur la mise en place de {topic} dans notre stack de démonstration {tags}",
            "Quelqu'un a-t-il des retours récents sur les performances de {topic} ? {tags}",
            "Résumé de la veille hebdomadaire portant sur {topic} et les formats ouverts {tags}",
            "Mise à jour planifiée demain concernant le service {topic} {tags}",
            "Session d'étude prévue cette semaine autour de {topic} et de la gouvernance {tags}",
        ],
        "negative": [
            "Déçu par la complexité de configuration rencontrée avec {topic} aujourd'hui {tags}",
            "Grosse lenteur et erreurs répétées sur {topic}, la latence devient problématique {tags}",
            "Panne frustrante liée à {topic} : plusieurs traitements ont échoué en chaîne {tags}",
            "Pas convaincu du tout par {topic} sous forte charge mémoire, gros ralentissements {tags}",
            "Documentation insuffisante pour déboguer efficacement {topic}, perte de temps {tags}",
            "Trop d'instabilité cette semaine avec {topic}, vivement un correctif fiable {tags}",
            "Mauvaise expérience sur {topic} : les connecteurs cassent après la mise à jour {tags}",
            "Consommation RAM excessive sur {topic}, difficile à tenir sur une machine locale {tags}",
        ],
    },
    "en": {
        "positive": [
            "Really impressed with {topic} performance today — clean setup and great speed {tags}",
            "Huge win deploying {topic} in our analytics stack, productivity is soaring {tags}",
            "Awesome walkthrough on {topic}! Practical, clear, and super helpful {tags}",
            "Loving how smooth {topic} feels for large-scale data workflows {tags}",
            "Big shoutout to the team behind {topic}, an amazing open-source milestone {tags}",
            "Seamless integration with {topic} on Docker — worked like a charm {tags}",
        ],
        "neutral": [
            "Sharing quick technical notes on setting up {topic} in a local lab {tags}",
            "Benchmark update for {topic}: baseline metrics are now queued for review {tags}",
            "Anyone comparing architectures built around {topic} right now? {tags}",
            "New release notes published for {topic} with updated configuration defaults {tags}",
            "Weekly engineering digest covering {topic} and dimensional modeling {tags}",
            "Scheduled maintenance check for the {topic} container later today {tags}",
        ],
        "negative": [
            "Frustrating outage caused by {topic} today — several jobs timed out {tags}",
            "Really struggling with memory overhead on {topic} under heavy batch loads {tags}",
            "Disappointed by breaking connector bugs after upgrading {topic} {tags}",
            "Latency spiked badly on {topic} and debugging the logs took way too long {tags}",
            "Hard to recommend {topic} when local setup fails silently with poor docs {tags}",
            "Too much instability with {topic} this week, hoping for a quick patch {tags}",
        ],
    },
}

VIRAL_PREFIX_FR = [
    "ALERTE TENDANCE :",
    "Ça explose sur les réseaux :",
    "Sujet le plus partagé du moment —",
    "Direct :",
]

VIRAL_PREFIX_EN = [
    "TRENDING NOW:",
    "Blowing up across feeds:",
    "Breaking discussion —",
    "Live update:",
]

# Commentaires synthétiques bilingues (SOC-8) corrélés à la polarité du post
COMMENT_TEMPLATES: dict[str, dict[str, list[str]]] = {
    "fr": {
        "positive": [
            "Totalement d'accord, super retour !",
            "Merci pour ce partage très clair.",
            "Bravo, résultats vraiment convaincants !",
            "Exactement ce qu'il nous fallait pour avancer.",
            "Top, je sauvegarde pour notre prochain sprint.",
            "Excellente approche, bien jouée l'équipe !",
        ],
        "neutral": [
            "Intéressant, vous avez testé avec quelle version ?",
            "Merci pour l'info, je vais regarder la documentation.",
            "Point noté, on en discutera en revue technique.",
            "Est-ce que la config est reproductible sur Docker ?",
            "Curieux de voir les benchmarks complets.",
            "Je partage le lien avec mon binôme pour avis.",
        ],
        "negative": [
            "On a eu exactement le même blocage hier.",
            "Vraiment pénible cette consommation mémoire…",
            "Oui, la doc manque d'exemples concrets.",
            "Espérons un correctif rapide sur la prochaine release.",
            "Même erreur de latence observée de notre côté.",
            "Franchement décevant sous forte charge.",
        ],
    },
    "en": {
        "positive": [
            "Totally agree, awesome write-up!",
            "Thanks for sharing this — super helpful.",
            "Great job, really impressive results!",
            "Bookmarking this for our next sprint.",
            "Clean architecture, love how practical it is.",
        ],
        "neutral": [
            "Interesting! Which version did you benchmark?",
            "Good to know, checking the docs later today.",
            "Have you tested this setup on Docker Compose?",
            "Curious to see the full latency metrics.",
            "Sharing this thread with my teammate.",
        ],
        "negative": [
            "Ran into the exact same issue yesterday.",
            "Memory overhead on local machines is tough.",
            "Yep, error logs are way too vague here.",
            "Hoping for a solid patch in the next release.",
            "Seeing similar latency spikes on our side.",
        ],
    },
}

REPLY_TEMPLATES: dict[str, list[str]] = {
    "fr": [
        "Merci pour ta réponse !",
        "Bien vu, je teste ça tout de suite.",
        "Oui, confirmé de mon côté aussi.",
        "Bonne question, je fais le point juste après.",
        "D'accord avec toi sur ce détail.",
    ],
    "en": [
        "Thanks for the reply!",
        "Good point, I'll test that right away.",
        "Confirmed on our side as well.",
        "Great question — following up shortly.",
        "Agreed, that matches what we observed.",
    ],
}
