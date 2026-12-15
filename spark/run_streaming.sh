#!/usr/bin/env bash
# Lance le job Spark STREAMING (Kafka -> MongoDB + HDFS) en continu.
set -euo pipefail

HDFS_URI=${HDFS_URI:-hdfs://namenode:8020}
MASTER=${SPARK_MASTER_URL:-spark://spark-master:7077}
KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-kafka:9092}

echo "[run_streaming] attente de Kafka (${KAFKA_BOOTSTRAP})..."
for i in $(seq 1 120); do
  if (exec 3<>"/dev/tcp/${KAFKA_BOOTSTRAP%%:*}/${KAFKA_BOOTSTRAP##*:}") 2>/dev/null; then
    break
  fi
  sleep 5
done
# laisser le producteur créer le topic
sleep 25
echo "[run_streaming] lancement de spark-submit (streaming)..."

exec spark-submit \
  --master "${MASTER}" \
  --deploy-mode client \
  --driver-memory 1g \
  --conf spark.executor.memory=1200m \
  --conf spark.executor.cores=2 \
  --conf spark.cores.max=2 \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.hadoop.fs.defaultFS="${HDFS_URI}" \
  --conf spark.hadoop.dfs.replication=2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 \
  /jobs/meteo_streaming.py
