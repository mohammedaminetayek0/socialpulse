"""SocialPulse BI — Page de statut initiale de l'environnement (SOC-5).

Vérifie en direct l'accessibilité des services sur le réseau socialpulse_net :
PostgreSQL DW, MinIO (S3), Kafka (KRaft) et Spark Master.
Les 4 tableaux de bord décisionnels seront implémentés en SOC-21 et SOC-22.
"""

import os
import socket
import psycopg2
import requests
import streamlit as st

st.set_page_config(
    page_title="SocialPulse — Statut Plateforme",
    page_icon="📊",
    layout="wide",
)

PG_HOST = os.getenv("POSTGRES_HOST", "postgres-dw")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "socialpulse_dw")
PG_USER = os.getenv("POSTGRES_USER", "socialpulse")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "socialpulse_dw_dev")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio-s3:9000")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-broker:29092")
SPARK_MASTER_URL = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")


def check_postgres() -> tuple[bool, str]:
    try:
        conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASSWORD, connect_timeout=3
        )
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(), count(*) FROM information_schema.schemata WHERE schema_name IN ('staging','dw','analytics');")
            db, n_schemas = cur.fetchone()
        conn.close()
        return True, f"Connecté ({db}, {n_schemas}/3 schémas prêts)"
    except Exception as exc:
        return False, str(exc)


def check_minio() -> tuple[bool, str]:
    try:
        r = requests.get(f"{MINIO_ENDPOINT}/minio/health/live", timeout=3)
        return r.status_code == 200, f"HTTP {r.status_code} ({MINIO_ENDPOINT})"
    except Exception as exc:
        return False, str(exc)


def check_tcp(host_port: str) -> tuple[bool, str]:
    try:
        clean = host_port.replace("spark://", "")
        host, port_s = clean.split(":")
        with socket.create_connection((host, int(port_s)), timeout=3):
            return True, f"Port TCP ouvert ({host}:{port_s})"
    except Exception as exc:
        return False, str(exc)


st.title("SocialPulse — Analytics Studio (SOC-5)")
st.caption("État en direct de l'infrastructure Docker Compose sur le réseau `socialpulse_net`.")

cols = st.columns(4)
checks = [
    ("PostgreSQL DW", *check_postgres()),
    ("MinIO (S3)", *check_minio()),
    ("Kafka (KRaft)", *check_tcp(KAFKA_BOOTSTRAP)),
    ("Spark Master", *check_tcp(SPARK_MASTER_URL)),
]

for col, (label, ok, msg) in zip(cols, checks):
    with col:
        if ok:
            st.success(f"**{label}**\n\n{msg}")
        else:
            st.error(f"**{label}**\n\n{msg}")

st.divider()
st.subheader("Prochaines vues (Sprint 3 — SOC-21 / SOC-22)")
st.info(
    "1. **Global Overview**  •  2. **Sentiment Intelligence**  •  "
    "3. **Trend Intelligence**  •  4. **User Intelligence**"
)
