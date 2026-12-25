-- ============================================================================
-- SocialPulse Data Warehouse — Initialisation PostgreSQL (SOC-5)
-- Les tables dimensionnelles (4 faits / 6 dimensions) seront ajoutées en SOC-12.
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS analytics;

COMMENT ON SCHEMA staging   IS 'Tables tampons de chargement depuis la couche Gold / NLP';
COMMENT ON SCHEMA dw        IS 'Modèle dimensionnel en étoile (4 faits, 6 dimensions)';
COMMENT ON SCHEMA analytics IS 'Vues matérialisées et agrégats OLAP pour Streamlit';
