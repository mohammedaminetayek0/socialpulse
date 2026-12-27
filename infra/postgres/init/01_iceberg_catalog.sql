-- ============================================================================
-- SocialPulse — Schéma dédié au catalogue JDBC Apache Iceberg (SOC-11)
-- Iceberg y crée automatiquement iceberg_tables et iceberg_namespace_properties.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS iceberg_catalog;
COMMENT ON SCHEMA iceberg_catalog IS 'Catalogue JDBC Apache Iceberg partagé entre SOC-11 (Bronze) et Spark (SOC-13+)';
