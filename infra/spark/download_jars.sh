#!/usr/bin/env bash
# ==============================================================================
# SocialPulse (SOC-11) — Télécharge les 8 JARs Iceberg / S3A / Kafka / PostgreSQL
# compatibles Apache Spark 3.5.3 (Scala 2.12, Hadoop 3.3.4) dans infra/spark/jars/
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_DIR="${SCRIPT_DIR}/jars"
BASE="https://repo1.maven.org/maven2"

JARS=(
  "org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar"
  "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
  "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
  "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar"
  "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar"
  "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar"
  "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"
  "org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar"
)

mkdir -p "${OUT_DIR}"
for rel in "${JARS[@]}"; do
  name="$(basename "${rel}")"
  dest="${OUT_DIR}/${name}"
  if [ -s "${dest}" ]; then
    echo "ALREADY PRESENT: ${name}"
    continue
  fi
  echo "Downloading ${name}..."
  curl -fSL -C - --retry 8 --retry-delay 2 --retry-all-errors "${BASE}/${rel}" -o "${dest}"
done

echo ""
echo "=== JARs prêts dans ${OUT_DIR} ==="
ls -lh "${OUT_DIR}/"
